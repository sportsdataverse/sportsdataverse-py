"""Processor invariants over ONE game's processed ESPN play-by-play frame.

The definitional rules in :mod:`tools.validation.checks.definitional` judge a
published dataset row by row. These judge the *processor output for a single
game* -- the ``plays_frame`` that ``NFLPlayProcess`` / ``CFBPlayProcess`` build
from an ESPN summary -- against football facts that must hold whatever the
text grammar of the era looked like: timeouts stay in [0, 3] and reset at the
half, field position is continuous within a drive, scores never decrease and
end at the header's final, possession flips on kicks, a touchdown ends at the
realized point value, flags agree with the play type, no raw play disappears
unexplained, the box score adds up to ESPN's, and every pass has a passer.

Both processors share the column vocabulary (``start.yardsToEndzone``,
``end.homeTeamTimeouts``, ``EP_end``, ``passer_player_name`` ...), so one rule
table serves both leagues. A rule whose columns are absent is skipped, not
failed.

:func:`evaluate` returns one :class:`RuleResult` per applicable rule, carrying
its denominator (``n_checked``) as well as its violation count, so a sweep can
report *rates* by league and era. :func:`run` is the harness-shaped wrapper
that turns fired rules into :class:`~sportsdataverse.validation.findings.Finding` records.

The invariants are grouped by number (``invariant`` on each result):

1. timeouts  2. field position  3. score  4. possession  5. down/distance
6. EP/WP     7. play-type flags 8. dropped/duplicated plays  9. box score
10. player attribution coverage  11. play order / type identity
12. game-level aggregations  13. clock seconds remaining (basketball)
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any

import polars as pl

from sportsdataverse.validation.box_reconcile import evaluate_box
from sportsdataverse.validation.findings import CheckContext, Finding, Severity

_SAMPLE_N = 5
_TEXT_CHARS = 140
_EPS = 1e-6
#: EP_end arrives as Float32 from some processors (6.92 -> 6.920000076...).
_FLOAT32_EPS = 1e-4

c = pl.col

#: Raw ESPN rows the processors drop on purpose (``__add_downs_data``).
DOCUMENTED_DROP_RE = r"(?i)end of|coin toss|end period|wins toss"

#: A replay-review clause quotes the ruling it is challenging ("... is challenging the
#: ruling on the field - \"Incomplete pass\". PLAY STANDS."), so the text after it
#: describes the *challenge*, not the play, and a rule that reads the text for the
#: play's own outcome strips it first.
REVIEW_TAIL_RE = r"(?i)(is challenging|under review|the previous play is under|\(original play:).*$"

#: ESPN play types that are a try (PAT / two-point / defensive conversion), not a scrimmage down.
TRY_RE = r"(?i)two.?point|extra point|conversion|\bPAT\b"

#: ESPN play types that ARE a pass / a rush by definition.
PASS_TYPES = (
    "Pass Reception",
    "Pass Completion",
    "Passing Touchdown",
    "Pass Incompletion",
    "Pass Interception Return",
    "Interception Return",
    "Interception Return Touchdown",
    "Sack",
)
RUSH_TYPES = ("Rush", "Rushing Touchdown")

#: Columns every sample row carries for triage (when present).
_BASE_SAMPLE_COLS = ("id", "period.number", "clock.displayValue", "type.text", "text")


@dataclass(frozen=True)
class RuleResult:
    """One rule's outcome on one game.

    Attributes:
        rule: Stable ``<group>.<name>`` identifier.
        invariant: Invariant group number (1-12, see module docstring).
        description: The definition a violating row breaks.
        n_checked: Rows (or teams / games) the rule applied to.
        n_violations: How many of those broke it.
        samples: Up to ``_SAMPLE_N`` offending rows with the columns that matter.
        severity: Severity when the rule fires.

    Example:
        The rules that fired on a processed game::

            from sportsdataverse.nfl import NFLPlayProcess

            proc = NFLPlayProcess(gameId=401671801)
            proc.espn_nfl_pbp()
            game = proc.run_processing_pipeline()
            from sportsdataverse.validation.pbp_invariants import evaluate
            [(r.rule, r.n_violations, r.n_checked) for r in evaluate(proc.plays_frame) if r.n_violations]

    See Also:
        * :func:`evaluate` -- returns one per applicable rule
    """

    rule: str
    invariant: int
    description: str
    n_checked: int
    n_violations: int
    samples: list[dict[str, Any]] = field(default_factory=list)
    severity: Severity = Severity.ERROR

    def to_dict(self) -> dict[str, Any]:
        return {
            "rule": self.rule,
            "invariant": self.invariant,
            "description": self.description,
            "n_checked": self.n_checked,
            "n_violations": self.n_violations,
            "samples": self.samples,
            "severity": self.severity.value,
        }


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------


def _t(name: str) -> pl.Expr:
    """A boolean flag column read as strictly True (null -> False)."""
    return (c(name) == True).fill_null(False)  # noqa: E712


def _has(frame: pl.DataFrame, *cols: str) -> bool:
    return all(col in frame.columns for col in cols)


def _sample(frame: pl.DataFrame, cols: tuple[str, ...]) -> list[dict[str, Any]]:
    keep = [col for col in dict.fromkeys(_BASE_SAMPLE_COLS + cols) if col in frame.columns]
    rows: list[dict[str, Any]] = frame.head(_SAMPLE_N).select(keep).to_dicts()
    for row in rows:
        if isinstance(row.get("text"), str):
            row["text"] = row["text"][:_TEXT_CHARS]
    return rows


def _row_rule(
    frame: pl.DataFrame,
    rule: str,
    invariant: int,
    description: str,
    scope: pl.Expr,
    violation: pl.Expr,
    cols: tuple[str, ...],
    *,
    severity: Severity = Severity.ERROR,
    sample_cols: tuple[str, ...] = (),
) -> RuleResult | None:
    """Count ``scope`` rows and the ``scope & violation`` subset.

    A scope row whose ``violation`` is undecidable (null inputs) leaves the
    denominator rather than passing silently. Returns None when the expressions
    reference a column the frame lacks.
    ``cols`` (and ``sample_cols``) only choose what a sample row shows.
    """
    try:
        marked = frame.with_columns(
            __scope=(scope & violation.is_not_null()).fill_null(False),
            __viol=(scope & violation).fill_null(False),
        )
    except pl.exceptions.ColumnNotFoundError:
        return None
    n_checked = int(marked.get_column("__scope").sum())
    bad = marked.filter(c("__viol"))
    return RuleResult(
        rule,
        invariant,
        description,
        n_checked,
        bad.height,
        _sample(bad, cols + sample_cols),
        severity,
    )


def _is_try() -> pl.Expr:
    """A point-after / two-point try (including a defensive conversion return)."""
    return c("type.text").str.contains(TRY_RE).fill_null(False)


def _scrimmage() -> pl.Expr:
    """A rush/pass play that is not a try (PAT / two-point attempt)."""
    return (_t("rush") | _t("pass")) & ~_is_try()


# ---------------------------------------------------------------------------
# 1. timeouts
# ---------------------------------------------------------------------------

_TO = ("start.homeTeamTimeouts", "start.awayTeamTimeouts", "end.homeTeamTimeouts", "end.awayTeamTimeouts")


def _is_timeout_row() -> pl.Expr:
    """A team timeout row: ESPN's ``Timeout`` type, or legacy timeout text on an unlabeled row.

    Official / TV / injury timeouts and the two-minute warning charge nobody.
    """
    text = c("text").fill_null("")
    typ = c("type.text").fill_null("")
    official = text.str.contains(r"(?i)official|\btv\b|injury|two.minute") | typ.str.contains(
        r"(?i)official|two.minute"
    )
    legacy = text.str.contains(r"(?i)^\s*timeout\b|\btimeout #\s*\d")
    return ((typ == "Timeout") | (legacy & ~_t("rush") & ~_t("pass"))) & ~official


def _timeouts(df: pl.DataFrame) -> list[RuleResult | None]:
    if not _has(df, *_TO, "period.number"):
        return []
    f = df.with_columns(
        # each overtime period is its own allotment (NFL re-allots for OT; NCAA one per OT period)
        __half=pl.when(c("period.number") <= 2)
        .then(1)
        .when(c("period.number") <= 4)
        .then(2)
        .otherwise(c("period.number")),
        __home_used=c("start.homeTeamTimeouts") - c("end.homeTeamTimeouts"),
        __away_used=c("start.awayTeamTimeouts") - c("end.awayTeamTimeouts"),
    ).with_columns(
        __prev_half=c("__half").shift(1),
        __prev_end_home=c("end.homeTeamTimeouts").shift(1),
        __prev_end_away=c("end.awayTeamTimeouts").shift(1),
        __first_2h=(c("__half") == 2) & (c("__half").shift(1) == 1),
        __is_to=_is_timeout_row(),
    )
    rng = pl.any_horizontal([~c(col).is_between(0, 3) for col in _TO])
    same_half = c("__half") == c("__prev_half")
    return [
        _row_rule(
            f,
            "timeouts.range",
            1,
            "timeouts remaining per team must be within [0, 3] in regulation",
            pl.all_horizontal([c(col).is_not_null() for col in _TO]) & (c("period.number") <= 4),
            rng,
            _TO,
        ),
        _row_rule(
            f,
            "timeouts.range_overtime",
            1,
            "timeouts remaining per team must be within [0, 3] in overtime (the allotment resets)",
            pl.all_horizontal([c(col).is_not_null() for col in _TO]) & (c("period.number") >= 5),
            rng,
            _TO,
        ),
        _row_rule(
            f,
            "timeouts.increase_within_half",
            1,
            "a team's timeouts remaining never increase within a half (each overtime period is its own allotment)",
            same_half,
            (c("end.homeTeamTimeouts") > c("__prev_end_home")) | (c("end.awayTeamTimeouts") > c("__prev_end_away")),
            _TO,
        ),
        _row_rule(
            f,
            "timeouts.second_half_reset",
            1,
            "both teams start the second half with 3 timeouts",
            c("__first_2h"),
            (c("start.homeTeamTimeouts") != 3) | (c("start.awayTeamTimeouts") != 3),
            _TO,
        ),
        _row_rule(
            f,
            "timeouts.timeout_row_not_charged",
            1,
            "a team timeout row decrements exactly one team (none charged)",
            c("__is_to"),
            (c("__home_used") + c("__away_used")) == 0,
            _TO,
            sample_cols=("homeTeamAbbrev", "awayTeamAbbrev", "homeTeamMascot", "awayTeamMascot"),
        ),
        _row_rule(
            f,
            "timeouts.timeout_row_charged_both",
            1,
            "a team timeout row decrements exactly one team (both charged)",
            c("__is_to"),
            (c("__home_used") > 0) & (c("__away_used") > 0),
            _TO,
            sample_cols=("homeTeamAbbrev", "awayTeamAbbrev", "homeTeamMascot", "awayTeamMascot"),
        ),
        _row_rule(
            f,
            "timeouts.charged_on_non_timeout_row",
            1,
            "only a timeout row may decrement a team's timeouts (second-half opener excluded)",
            ~c("__is_to") & ~c("__first_2h").fill_null(False),
            (c("__home_used") != 0) | (c("__away_used") != 0),
            _TO,
        ),
    ]


# ---------------------------------------------------------------------------
# 2. field position
# ---------------------------------------------------------------------------


def _field_position(df: pl.DataFrame) -> list[RuleResult | None]:
    out: list[RuleResult | None] = [
        _row_rule(
            df,
            "ytg.start_range",
            2,
            "start yards-to-endzone must be within [0, 100]",
            c("start.yardsToEndzone").is_not_null(),
            ~c("start.yardsToEndzone").is_between(0, 100),
            ("start.yardsToEndzone",),
        ),
        _row_rule(
            df,
            "ytg.end_range",
            2,
            "end yards-to-endzone must be within [0, 100]",
            c("end.yardsToEndzone").is_not_null(),
            ~c("end.yardsToEndzone").is_between(0, 100),
            ("end.yardsToEndzone",),
        ),
    ]
    if _has(df, "start.downDistanceText", "homeTeamAbbrev", "awayTeamAbbrev", "homeTeamId", "start.pos_team.id"):
        # "3rd & 3 at HOU 32": the spot ESPN prints next to the down. The side is
        # resolved against the offense/defense abbreviation when it matches;
        # otherwise only the two mirror values are admissible.
        spot = c("start.downDistanceText").str.extract_groups(r"at (?:([A-Za-z&\.]{2,6}) )?(\d{1,2})$")
        home = c("start.pos_team.id").cast(pl.Int64) == c("homeTeamId").cast(pl.Int64)
        f = df.with_columns(
            __side=spot.struct.field("1").str.to_uppercase(),
            __yl=spot.struct.field("2").cast(pl.Int64, strict=False),
            __off=pl.when(home).then(c("homeTeamAbbrev")).otherwise(c("awayTeamAbbrev")).str.to_uppercase(),
            __def=pl.when(home).then(c("awayTeamAbbrev")).otherwise(c("homeTeamAbbrev")).str.to_uppercase(),
        ).with_columns(
            __text_ytg=pl.when(c("__yl") == 50)
            .then(50)
            .when(c("__side") == c("__off"))
            .then(100 - c("__yl"))
            .when(c("__side") == c("__def"))
            .then(c("__yl"))
            .otherwise(None),
        )
        out.append(
            _row_rule(
                f,
                "ytg.start_matches_down_distance_text",
                2,
                "start yards-to-endzone agrees with the spot in ESPN's own downDistanceText",
                # "at GASO 0" is ESPN's placeholder on some penalty rows, not a spot
                _scrimmage() & c("__yl").is_between(1, 50) & c("start.yardsToEndzone").is_not_null(),
                pl.when(c("__text_ytg").is_not_null())
                .then(c("start.yardsToEndzone") != c("__text_ytg"))
                .otherwise((c("start.yardsToEndzone") != c("__yl")) & (c("start.yardsToEndzone") != 100 - c("__yl"))),
                ("start.downDistanceText", "start.yardsToEndzone", "__text_ytg", "__side", "__off"),
            )
        )
    if _has(df, "rush", "pass", "type.text", "start.yardsToEndzone"):
        out.append(
            _row_rule(
                df,
                "ytg.scrimmage_start_1_99",
                2,
                "a scrimmage play starts 1-99 yards from the endzone",
                _scrimmage(),
                ~c("start.yardsToEndzone").is_between(1, 99),
                ("rush", "pass", "type.text", "start.yardsToEndzone"),
            )
        )
    return out + _field_progression(df)


def _field_progression(df: pl.DataFrame) -> list[RuleResult | None]:
    """Check consecutive spots and scoring distances after the static field checks."""
    out: list[RuleResult | None] = []
    cols = ("rush", "pass", "type.text", "drive.id", "period.number", "start.pos_team.id", "end.pos_team.id")
    if _has(df, *cols, "start.yardsToEndzone", "end.yardsToEndzone"):
        f = df.with_columns(__scrim=_scrimmage()).with_columns(
            __prev_scrim=c("__scrim").shift(1),
            __prev_end_ytg=c("end.yardsToEndzone").shift(1),
            __prev_drive=c("drive.id").shift(1),
            __prev_period=c("period.number").shift(1),
            __prev_end_pos=c("end.pos_team.id").shift(1),
            __prev_start_pos=c("start.pos_team.id").shift(1),
            __prev_score=(_t("scoringPlay") | _t("td_play")).shift(1)
            if _has(df, "scoringPlay", "td_play")
            else pl.lit(False),
            __prev_id=c("id").shift(1),
        )
        scope = (
            c("__scrim")
            & c("__prev_scrim").fill_null(False)
            & (c("drive.id") == c("__prev_drive"))
            & (c("period.number") == c("__prev_period"))
            & (c("__prev_start_pos") == c("start.pos_team.id"))
            & (c("__prev_end_pos") == c("start.pos_team.id"))
            & ~c("__prev_score").fill_null(False)
        )
        out.append(
            _row_rule(
                f,
                "ytg.continuity",
                2,
                "a scrimmage play starts where the previous same-drive scrimmage play ended",
                scope,
                c("__prev_end_ytg") != c("start.yardsToEndzone"),
                ("__prev_id", "__prev_end_ytg", "start.yardsToEndzone"),
                severity=Severity.WARN,
            )
        )
    td_scope_cols = ("rush_td", "pass_td", "penalty_flag", "fumble_vec", "start.yardsToEndzone")
    if _has(df, *td_scope_cols, "yds_rushed", "yds_receiving"):
        f = df.with_columns(
            __gained=pl.when(_t("rush_td")).then(c("yds_rushed")).otherwise(c("yds_receiving")),
        )
        scope = (_t("rush_td") ^ _t("pass_td")) & ~_t("penalty_flag") & ~_t("fumble_vec") & _scrimmage() & _offense_td()
        out.append(
            _row_rule(
                f,
                "ytg.td_start_eq_yards_gained",
                2,
                "a rushing/receiving TD gains exactly the start yards-to-endzone",
                scope,
                c("__gained") != c("start.yardsToEndzone"),
                td_scope_cols + ("__gained", "statYardage", "type.text", "rush", "pass"),
            )
        )
        if "statYardage" in df.columns:
            out.append(
                _row_rule(
                    f,
                    "ytg.td_start_eq_stat_yardage",
                    2,
                    "ESPN statYardage on a rushing/receiving TD equals the start yards-to-endzone",
                    scope,
                    c("statYardage") != c("start.yardsToEndzone"),
                    td_scope_cols + ("statYardage", "type.text", "rush", "pass"),
                    severity=Severity.WARN,
                )
            )
    return out


# ---------------------------------------------------------------------------
# 3. score
# ---------------------------------------------------------------------------

_SCORE = ("start.homeScore", "start.awayScore", "end.homeScore", "end.awayScore")


def header_final_score(summary: dict[str, Any] | None) -> tuple[int | None, int | None]:
    """``(home, away)`` final score from an ESPN summary header, ``(None, None)`` when absent.

    Args:
        summary: a raw ESPN summary payload (``header.competitions[0].competitors[]``).

    Returns:
        tuple[int | None, int | None]: each side's ``score`` as an integer; a side whose score is
        missing or not numeric stays ``None``.

    Example:
        A final score from the raw summary::

            from sportsdataverse.nfl import espn_nfl_summary

            summary = espn_nfl_summary(event_id=401671801, return_parsed=False)
            from sportsdataverse.validation.pbp_invariants import header_final_score
            header_final_score(summary)

    See Also:
        * :func:`evaluate` -- the rule table this input feeds
    """
    home = away = None
    try:
        comps = summary["header"]["competitions"][0]["competitors"]  # type: ignore[index]
    except (KeyError, IndexError, TypeError):
        return None, None
    for comp in comps or []:
        try:
            score = int(float(comp.get("score")))
        except (TypeError, ValueError):
            continue
        if comp.get("homeAway") == "home":
            home = score
        elif comp.get("homeAway") == "away":
            away = score
    return home, away


#: Points one play can add to one team.
_SCORE_DELTAS = [0.0, 1.0, 2.0, 3.0, 6.0, 7.0, 8.0]


def _score(df: pl.DataFrame, summary: dict[str, Any] | None) -> list[RuleResult | None]:
    if not _has(df, *_SCORE):
        return []
    f = df.with_columns(
        __dh=c("end.homeScore") - c("start.homeScore"),
        __da=c("end.awayScore") - c("start.awayScore"),
        __prev_end_home=c("end.homeScore").shift(1),
        __prev_end_away=c("end.awayScore").shift(1),
        __row=pl.int_range(pl.len()),
    ).with_columns(__delta=c("__dh") + c("__da"))
    not_first = c("__row") > 0
    scoring = _t("scoringPlay") if "scoringPlay" in df.columns else pl.lit(False)
    if "scoring_play" in df.columns:
        scoring = scoring | _t("scoring_play")
    out: list[RuleResult | None] = [
        _row_rule(
            f,
            "score.monotone",
            3,
            "a team's score never decreases from one play to the next",
            not_first,
            (c("end.homeScore") < c("__prev_end_home")) | (c("end.awayScore") < c("__prev_end_away")),
            _SCORE + ("__prev_end_home", "__prev_end_away", "homeScore", "awayScore", "scoringPlay"),
        ),
        _row_rule(
            f,
            "score.change_on_non_scoring_play",
            3,
            "the score changes only on a scoring play",
            ~scoring,
            c("__delta") != 0,
            _SCORE + ("scoringPlay", "homeScore", "awayScore"),
            severity=Severity.WARN,
        ),
        _row_rule(
            f,
            "score.scoring_play_without_change",
            3,
            "an ESPN scoring play changes the score",
            _t("scoringPlay") if "scoringPlay" in df.columns else pl.lit(False),
            c("__delta") == 0,
            _SCORE + ("scoringPlay", "homeScore", "awayScore"),
            severity=Severity.WARN,
        ),
        _row_rule(
            f,
            "score.delta_value",
            3,
            "a single play adds 1, 2, 3, 6, 7 or 8 points to one team",
            c("__delta") != 0,
            # Float64 compare: a pandas hop or float parquet makes the scores Float64, and polars 2.0
            # refuses an Int list against a Float column; a fractional delta still fails the rule.
            ~c("__dh").cast(pl.Float64).is_in(_SCORE_DELTAS)
            | ~c("__da").cast(pl.Float64).is_in(_SCORE_DELTAS)
            | ((c("__dh") != 0) & (c("__da") != 0)),
            _SCORE + ("__dh", "__da", "scoringPlay"),
        ),
    ]
    home, away = header_final_score(summary)
    if home is not None and away is not None and df.height:
        last = f.tail(1)
        bad = last.filter(((c("end.homeScore") != home) | (c("end.awayScore") != away)).fill_null(True))
        out.append(
            RuleResult(
                "score.final_matches_header",
                3,
                "the last play's end score equals the header final score",
                1,
                bad.height,
                [{**r, "header_home": home, "header_away": away} for r in _sample(bad, _SCORE)],
            )
        )
    return out


# ---------------------------------------------------------------------------
# 4. possession
# ---------------------------------------------------------------------------


def _possession(df: pl.DataFrame) -> list[RuleResult | None]:
    need = ("rush", "pass", "type.text", "start.pos_team.id")
    if not _has(df, *need):
        return []
    out: list[RuleResult | None] = []
    if _has(df, "drive.team.abbreviation", "homeTeamAbbrev", "awayTeamAbbrev", "homeTeamId", "awayTeamId"):
        f = df.with_columns(
            __drive_team=pl.when(c("drive.team.abbreviation") == c("homeTeamAbbrev"))
            .then(c("homeTeamId"))
            .when(c("drive.team.abbreviation") == c("awayTeamAbbrev"))
            .then(c("awayTeamId"))
            .otherwise(None)
            .cast(pl.Int64),
        )
        out.append(
            _row_rule(
                f,
                "poss.offense_matches_drive_team",
                4,
                "a scrimmage play's offense is the team ESPN credits with the drive",
                _scrimmage() & c("__drive_team").is_not_null(),
                c("start.pos_team.id").cast(pl.Int64) != c("__drive_team"),
                need + ("drive.id", "drive.team.abbreviation", "__drive_team"),
            )
        )
    if "drive.id" in df.columns:
        s = df.filter(_scrimmage()).with_columns(
            __prev_pos=c("start.pos_team.id").shift(1).over("drive.id"),
            __prev_id=c("id").shift(1).over("drive.id"),
        )
        out.append(
            _row_rule(
                s,
                "poss.offense_constant_within_drive",
                4,
                "consecutive scrimmage plays of one ESPN drive share an offense",
                c("__prev_pos").is_not_null(),
                c("start.pos_team.id") != c("__prev_pos"),
                need + ("drive.id", "__prev_id", "__prev_pos"),
            )
        )
    if _has(df, "end.pos_team.id", "period.number"):
        n = (
            df.with_columns(__scrim=_scrimmage())
            .filter(c("__scrim"))
            .with_columns(
                __next_pos=c("start.pos_team.id").shift(-1),
                __next_period=c("period.number").shift(-1),
                __next_id=c("id").shift(-1),
            )
        )
        kept_ball = (
            (c("__next_pos") == c("start.pos_team.id"))
            & (c("__next_period") == c("period.number"))
            & ~_t("scoringPlay")
            & ~_t("td_play")
        )
        out.append(
            _row_rule(
                n,
                "poss.end_team_flips_without_change",
                4,
                "a scrimmage play whose offense also runs the next scrimmage play keeps end.pos_team == start.pos_team",
                kept_ball,
                c("end.pos_team.id") != c("start.pos_team.id"),
                need + ("end.pos_team.id", "__next_id", "__next_pos", "wpa"),
            )
        )
    return out + _possession_after_kicks(df, need)


def _possession_after_kicks(df: pl.DataFrame, need: tuple[str, ...]) -> list[RuleResult | None]:
    out: list[RuleResult | None] = []
    if _has(df, "punt", "kickoff_play", "penalty_flag", "fumble_vec", "td_play", "period.number"):
        k = (
            df.with_columns(__scrim=_scrimmage(), __row=pl.int_range(pl.len()))
            .filter(c("__scrim") | _t("punt") | _t("kickoff_play"))
            .with_columns(
                __next_pos=c("start.pos_team.id").shift(-1),
                __next_scrim=c("__scrim").shift(-1),
                __next_period=c("period.number").shift(-1),
                __next_id=c("id").shift(-1),
            )
        )
        clean = (
            ~_t("penalty_flag")
            & ~_t("fumble_vec")
            & ~_t("td_play")
            & c("__next_scrim").fill_null(False)
            & (c("__next_period") == c("period.number"))
            & ~c("text").str.contains(r"(?i)muff|recovered by|fake|onside|on-side|no play").fill_null(False)
        )
        out.append(
            _row_rule(
                k,
                "poss.punt_changes_possession",
                4,
                "the first scrimmage play after a clean punt belongs to the receiving team",
                _t("punt") & ~_t("punt_blocked") & clean if "punt_blocked" in df.columns else _t("punt") & clean,
                c("__next_pos") == c("start.pos_team.id"),
                need + ("__next_id", "__next_pos"),
            )
        )
        out.append(
            _row_rule(
                k,
                "poss.kickoff_receiver_gets_ball",
                4,
                "the first scrimmage play after a clean kickoff belongs to the kickoff row's pos_team (receiver)",
                _t("kickoff_play") & clean,
                c("__next_pos") != c("start.pos_team.id"),
                need + ("__next_id", "__next_pos"),
            )
        )
    return out


# ---------------------------------------------------------------------------
# 5. down / distance
# ---------------------------------------------------------------------------


def _down_distance(df: pl.DataFrame) -> list[RuleResult | None]:
    need = ("rush", "pass", "type.text")
    goal = (
        c("start.downDistanceText").str.contains(r"(?i)goal").fill_null(False)
        if "start.downDistanceText" in df.columns
        else pl.lit(False)
    )
    return [
        _row_rule(
            df,
            "down.scrimmage_down_1_4",
            5,
            "a scrimmage play starts on down 1-4",
            _scrimmage(),
            ~c("start.down").is_between(1, 4) | c("start.down").is_null(),
            need + ("start.down", "start.distance"),
        ),
        _row_rule(
            df,
            "down.scrimmage_distance_ge_1",
            5,
            "a scrimmage play needs at least 1 yard for a first down",
            _scrimmage(),
            (c("start.distance") < 1) | c("start.distance").is_null(),
            need + ("start.down", "start.distance", "start.yardsToEndzone"),
        ),
        _row_rule(
            df,
            "down.distance_le_ytg",
            5,
            "distance to the first-down line cannot exceed distance to the endzone",
            _scrimmage(),
            c("start.distance") > c("start.yardsToEndzone"),
            need + ("start.down", "start.distance", "start.yardsToEndzone", "start.downDistanceText"),
        ),
        _row_rule(
            df,
            "down.goal_to_go_distance_eq_ytg",
            5,
            "on goal-to-go the distance equals the yards to the endzone",
            _scrimmage() & goal,
            c("start.distance") != c("start.yardsToEndzone"),
            need + ("start.down", "start.distance", "start.yardsToEndzone", "start.downDistanceText"),
        ),
    ]


# ---------------------------------------------------------------------------
# 6. EP / WP
# ---------------------------------------------------------------------------


def home_result(summary: dict[str, Any] | None) -> float | None:
    """1.0 home win, 0.0 home loss, 0.5 tie; None when the header has no final score.

    Args:
        summary: a raw ESPN summary payload.

    Returns:
        float | None: the home side's result, from :func:`header_final_score`.

    Example:
        The result the final-WP rules compare against::

            from sportsdataverse.nfl import espn_nfl_summary

            summary = espn_nfl_summary(event_id=401671801, return_parsed=False)
            from sportsdataverse.validation.pbp_invariants import home_result
            home_result(summary)

    See Also:
        * :func:`evaluate` -- the rule table this input feeds
    """
    home, away = header_final_score(summary)
    if home is None or away is None:
        return None
    return 1.0 if home > away else 0.0 if home < away else 0.5


def _offense_td() -> pl.Expr:
    return (_t("rush_td") | _t("pass_td")) & ~c("type.text").str.contains(
        r"(?i)interception|fumble|punt|kickoff|blocked|safety|defensive"
    ).fill_null(False)


#: TD text that carries the try's result (PAT folded into the TD row).
_PAT_IN_TEXT_RE = r"(?i)extra point|kick\)|kick is|\bpat\b|two-point|two point|2-pt|2pt|conversion"
#: ...and says the try failed.
_PAT_FAILED_RE = (
    r"(?i)extra point is no good|extra point.{0,40}blocked|kick is (no good|blocked)|kick (failed|blocked|missed)"
    r"|pat (failed|missed|blocked)|(two-point|two point|2-pt|conversion).{0,60}(fail|no good|incomplete)"
)


def _cfb_accounting(df: pl.DataFrame, summary: dict[str, Any] | None) -> list[RuleResult | None]:
    """Diagnose misattribution even when the final board and total WPA balance.

    These are review signals, since ESPN can omit tries or refile a play.
    Do not impute a missing probability or adjust a model output here.
    """
    out: list[RuleResult | None] = []
    if df.is_empty():
        return out
    wp = ("wp_before", "wp_after", "wpa", "home_wp_before", "home_wp_after")
    if _has(df, *wp):
        complete = pl.all_horizontal([c(k).is_finite().fill_null(False) for k in wp])
        out.append(
            _row_rule(
                df,
                "wp.play_coverage",
                6,
                "Every modeled play has finite probability endpoints and WPA",
                pl.lit(True),
                ~complete,
                wp,
                severity=Severity.WARN,
            )
        )
        signed = (
            pl.when(c("start.pos_team.id").cast(pl.String) == c("homeTeamId").cast(pl.String))
            .then(c("wpa"))
            .otherwise(-c("wpa"))
        )
        out.append(
            _row_rule(
                df,
                "wp.play_accounting",
                6,
                "WPA agrees with both the offense and home probability changes",
                complete & c("start.pos_team.id").is_not_null() & c("homeTeamId").is_not_null(),
                ((c("wp_after") - c("wp_before") - c("wpa")).abs() > _FLOAT32_EPS)
                | ((c("home_wp_after") - c("home_wp_before") - signed).abs() > _FLOAT32_EPS),
                (*wp, "start.pos_team.id", "homeTeamId"),
                severity=Severity.WARN,
            )
        )
        result = home_result(summary)
        if result is not None:
            # Existing aggregate rules drop nulls before selecting the last play.
            out.append(
                _row_rule(
                    df.tail(1),
                    "wp.terminal_row",
                    6,
                    "The actual last play settles at the header result",
                    pl.lit(True),
                    (~c("home_wp_after").is_finite() | ((c("home_wp_after") - result).abs() > _EPS)).fill_null(True),
                    ("home_wp_after",),
                    severity=Severity.WARN,
                )
            )
    if _has(df, "period", "start.pos_team.id", "start.yardLine", "start.yardsToEndzone", "start.down", "EP_start"):
        follow = df.with_columns(
            c(k).shift(-1).alias("next." + k)
            for k in ("period", "start.pos_team.id", "start.yardLine", "start.yardsToEndzone", "start.down", "EP_start")
        )
        out.append(
            _row_rule(
                follow,
                "ep.mirrored_next_snap",
                6,
                "A first down at the same physical spot for the same team must not mirror the EP input",
                (c("period") <= 4)
                & (c("period") == c("next.period"))
                & (c("end.pos_team.id") == c("next.start.pos_team.id"))
                & (c("end.yardLine") == c("next.start.yardLine"))
                & (c("next.start.down") == 1)
                & ~_t("scoringPlay")
                & c("type.text").str.contains(r"(?i)punt|kickoff|interception|rush|pass|fumble"),
                (c("end.yardsToEndzone") != 50) & (c("end.yardsToEndzone") + c("next.start.yardsToEndzone") == 100),
                ("end.yardsToEndzone", "next.start.yardsToEndzone", "EP_end", "next.EP_start"),
                severity=Severity.WARN,
            )
        )
    if _has(df, "id", "start.homeScore", "start.awayScore", "homeScore", "awayScore"):
        out.append(_cfb_scoring_events(df, summary))
    return out


def _cfb_scoring_events(df: pl.DataFrame, summary: dict[str, Any] | None) -> RuleResult | None:
    """Compare both sides of each matched event to a complete cumulative summary."""
    events = (summary or {}).get("scoringPlays")
    if not isinstance(events, list) or not events:
        return None
    previous = (0, 0)
    boards = {}
    for event in events:
        if not isinstance(event, dict) or event.get("id") is None:
            return None
        key = str(event["id"])
        home, away = _espn_int(event.get("homeScore")), _espn_int(event.get("awayScore"))
        if key in boards or home is None or away is None:
            return None
        dh, da = home - previous[0], away - previous[1]
        if min(dh, da) != 0 or max(dh, da) not in (1, 2, 3, 6, 7, 8):
            return None
        boards[key] = (*previous, home, away)
        previous = home, away
    if previous != header_final_score(summary):
        return None
    checked = 0
    bad = []
    cols = ("start.homeScore", "start.awayScore", "homeScore", "awayScore")
    for play, *values in df.select("id", *cols).iter_rows():
        expected = boards.get(str(play))
        if expected is None:
            continue
        checked += 1
        if tuple(values) != expected:
            bad.append({"id": play, "expected": list(expected), "observed": values})
    return RuleResult(
        "score.event_board",
        3,
        "Matched scores agree with the summary before and after the event (home, away, home, away)",
        checked,
        len(bad),
        bad[:_SAMPLE_N],
        severity=Severity.WARN,
    )


def _ep_wp(df: pl.DataFrame, summary: dict[str, Any] | None) -> list[RuleResult | None]:
    return _expected_points_rules(df) + _win_probability_rules(df, summary)


def _expected_points_rules(df: pl.DataFrame) -> list[RuleResult | None]:
    out: list[RuleResult | None] = [
        _row_rule(
            df,
            "ep.start_range",
            6,
            "EP_start must be within [-7, 7]",
            c("EP_start").is_not_null(),
            ~c("EP_start").is_between(-7 - _EPS, 7 + _EPS),
            ("EP_start",),
        ),
    ]
    if _has(df, "EP_end", "scoring_play", "td_play", "safety"):
        out.append(
            _row_rule(
                df,
                "ep.end_range_non_scoring",
                6,
                "EP_end of a non-scoring play must be within [-7, 7]",
                c("EP_end").is_not_null() & ~_t("scoring_play") & ~_t("td_play") & ~_t("safety"),
                ~c("EP_end").is_between(-7 - _EPS, 7 + _EPS),
                ("EP_start", "EP_end", "EPA"),
            )
        )
    if _has(df, "rush_td", "pass_td", "type.text", "EP_end"):
        td = _offense_td() & c("EP_end").is_not_null()
        text = c("text").fill_null("")
        out += [
            _row_rule(
                df,
                "ep.offense_td_end_not_realized",
                6,
                "an offensive TD's EP_end is a realized value (6, 7 or 8), not a model estimate",
                td,
                ~pl.any_horizontal([(c("EP_end") - v).abs() < _FLOAT32_EPS for v in (6.0, 6.92, 7.0, 8.0)]),
                ("EP_start", "EP_end", "EPA", "rush_td", "pass_td"),
            ),
            _row_rule(
                df,
                "ep.offense_td_pat_in_text_unresolved",
                6,
                "a TD whose text carries the try result ends at 6/7/8, not the 6.92 unknown-PAT fallback",
                td & text.str.contains(_PAT_IN_TEXT_RE),
                (c("EP_end") - 6.92).abs() < _FLOAT32_EPS,
                ("EP_start", "EP_end", "EPA"),
            ),
            _row_rule(
                df,
                "ep.offense_td_failed_try_scored_as_made",
                6,
                "a TD whose try failed (text) ends at 6, not 6.92/7",
                td & text.str.contains(_PAT_FAILED_RE),
                c("EP_end") > 6 + _FLOAT32_EPS,
                ("EP_start", "EP_end", "EPA"),
            ),
        ]
    if _has(df, "EPA", "EP_end", "EP_start", "penalty_in_text", "end_of_half", "type.text"):
        out.append(
            _row_rule(
                df,
                "ep.epa_identity",
                6,
                "EPA = EP_end - EP_start outside the penalty-in-text / end-of-half / clock-stoppage overlays",
                c("EPA").is_not_null()
                & ~_t("penalty_in_text")
                & ~_t("end_of_half")
                & ~c("type.text").str.contains(r"(?i)timeout|end of|two.minute").fill_null(False),
                (c("EPA") - (c("EP_end") - c("EP_start"))).abs() > 1e-4,
                ("EP_start", "EP_end", "EPA"),
                severity=Severity.WARN,
            )
        )
    return out


def _win_probability_rules(df: pl.DataFrame, summary: dict[str, Any] | None) -> list[RuleResult | None]:
    out = [
        _row_rule(
            df,
            f"wp.{col}_range",
            6,
            f"{col} must be within [0, 1]",
            c(col).is_not_null(),
            ~c(col).is_between(-_EPS, 1 + _EPS),
            (col,),
        )
        for col in ("wp_before", "wp_after")
    ]
    if _has(df, "home_wp_before", "home_wp_after"):
        f = df.with_columns(__next_home_wp_before=c("home_wp_before").shift(-1))
        out.append(
            _row_rule(
                f,
                "wp.home_wp_continuity",
                6,
                "a play's home_wp_after equals the next play's home_wp_before (|diff| <= 0.05)",
                c("__next_home_wp_before").is_not_null() & c("home_wp_after").is_not_null(),
                (c("home_wp_after") - c("__next_home_wp_before")).abs() > 0.05,
                ("home_wp_before", "home_wp_after", "__next_home_wp_before"),
                severity=Severity.WARN,
            )
        )
        if _has(df, "start.pos_team.id", "end.pos_team.id"):
            out.append(
                _row_rule(
                    f,
                    "wp.home_wp_after_complemented",
                    6,
                    "home_wp_after is not the complement of the next play's home_wp_before (perspective flip)",
                    c("__next_home_wp_before").is_not_null()
                    & c("home_wp_after").is_not_null()
                    & (c("start.pos_team.id") != c("end.pos_team.id")),
                    ((c("home_wp_after") - (1 - c("__next_home_wp_before"))).abs() < 0.01)
                    & ((c("home_wp_after") - c("__next_home_wp_before")).abs() > 0.05),
                    ("start.pos_team.id", "end.pos_team.id", "home_wp_after", "__next_home_wp_before", "wpa"),
                )
            )
        result = home_result(summary)
        if result is not None and df.height:
            nn = df.filter(c("home_wp_after").is_not_null() & c("home_wp_before").is_not_null())
            # each end read on its own: a row can carry one side only (a CFB shootout attempt left
            # unknown keeps wp_after when it ends the game, 401309856)
            after = df.get_column("home_wp_after").drop_nulls()
            before = df.get_column("home_wp_before").drop_nulls()
            if after.len() and before.len():
                last_after = float(after[-1])
                first_before = float(before[0])
                bad = abs(last_after - result) > 0.1
                out.append(
                    RuleResult(
                        "wp.final_home_wp_matches_result",
                        6,
                        "the last play's home_wp_after is within 0.1 of the game result",
                        1,
                        int(bad),
                        [{"home_wp_after_last": last_after, "home_result": result}] if bad else [],
                    )
                )
                # The season export replaces pos_team with a display name.
                team_id = "start.pos_team.id" if "start.pos_team.id" in df.columns else "pos_team"
                if _has(df, "wpa", team_id, "homeTeamId"):
                    home_wpa = float(
                        nn.select(
                            pl.when(c(team_id).cast(pl.String) == c("homeTeamId").cast(pl.String))
                            .then(c("wpa"))
                            .otherwise(-c("wpa"))
                            .sum()
                        ).item()
                        or 0.0
                    )
                    drift = home_wpa - (result - first_before)
                    out.append(
                        RuleResult(
                            "wp.wpa_sums_to_result",
                            6,
                            "home-signed WPA sums to (result - first home_wp_before) within 0.1",
                            1,
                            int(abs(drift) > 0.1),
                            [
                                {
                                    "home_wpa_sum": home_wpa,
                                    "result_minus_first_wp": result - first_before,
                                    "drift": drift,
                                }
                            ]
                            if abs(drift) > 0.1
                            else [],
                            Severity.WARN,
                        )
                    )
    return out


# ---------------------------------------------------------------------------
# 7. play-type <-> flag consistency
# ---------------------------------------------------------------------------


#: ``cfb_pbp``'s patterns for its credit to the spot of a foul, copied (validation does not import the processors; a
#: test pins them equal): a run's credited yards ("rush right for 6 yards gain (2) to the HOW00 TOUCHDOWN nullified by
#: penalty", 401858439), a catch's end and the foul's enforcement spot ("for 44 yards to the OSU00 ... 10 yards from
#: OSU42 to OSU32", 401752946).
_CREDITED_RUSH_RE = r"for -?\d+ yards?(?: gain| loss)? \((-?\d+)\)"
_CATCH_END_RE = r"for -?\d+ yards? to the (\w+?\d+)"
_ENFORCED_FROM_RE = r"yards? from (\w+?\d+) to "


def _credited_to_spot(df: pl.DataFrame) -> tuple[pl.Expr, pl.Expr]:
    """(run, catch): the rows ``cfb_pbp._credit_to_spot_of_foul`` credits to the spot of a foul, by its own guards.

    A run takes the text's parenthetical when ESPN's ``statYardage`` agrees, or on a run ESPN typed ``Penalty`` when it
    is no more than the gain and at least -30. A completed catch, not fumbled, whose foul is enforced from a spot other
    than its end and whose text has no "NO PLAY", takes ``statYardage``. False where the frame lacks an input.
    """
    have = set(df.columns)
    text = c("text").fill_null("")
    stat = c("statYardage").cast(pl.Int64, strict=False)
    run = catch = pl.lit(False)
    if {"text", "rush", "yds_rushed", "statYardage", "type.text"} <= have:
        credited = text.str.extract(_CREDITED_RUSH_RE, 1).cast(pl.Int64, strict=False)
        gain = text.str.extract(r"for (-?\d+) yards?(?: gain| loss)? \(", 1).cast(pl.Int64, strict=False) * pl.when(
            text.str.contains(r"for -?\d+ yards? loss \(")
        ).then(-1).otherwise(1)
        penalty_typed = (c("type.text") == "Penalty") & (credited <= gain) & (credited >= -30)
        run = (
            _t("rush")
            & (c("yds_rushed").cast(pl.Int64, strict=False) == credited)
            & ((credited == stat) | penalty_typed)
        )
    if {"text", "completion", "yds_receiving", "statYardage"} <= have:
        end, frm = (text.str.extract(rx, 1).str.replace(r"^\D*50$", "50") for rx in (_CATCH_END_RE, _ENFORCED_FROM_RE))
        catch = (
            _t("completion")
            & ((c("fumble_vec") == False) if "fumble_vec" in have else pl.lit(True))
            & text.str.contains("PENALTY")
            & (text.str.contains("NO PLAY") == False)
            & (end != frm)
            & (c("yds_receiving").cast(pl.Int64, strict=False) == stat)
        )
    return run.fill_null(False), catch.fill_null(False)


def _flags(df: pl.DataFrame) -> list[RuleResult | None]:
    typ = c("type.text").fill_null("")
    text = c("text").fill_null("")
    orig = c("orig_play_type").fill_null("") if "orig_play_type" in df.columns else typ
    no_play = _t("penalty_no_play")
    credited_run, credited_catch = _credited_to_spot(df)
    return [
        *_scrimmage_flags(df, typ, text, no_play),
        *_scoring_and_penalty_flags(df, typ, no_play, credited_run, credited_catch),
        *_kicking_flags(df, typ, orig, no_play),
        _row_rule(
            df,
            "flags.rush_pass_not_scrimmage",
            7,
            "a rush/pass play (not a try) is a scrimmage_play",
            _scrimmage(),
            ~_t("scrimmage_play"),
            ("rush", "pass", "scrimmage_play", "type.text"),
        ),
    ]


def _scrimmage_flags(df: pl.DataFrame, typ: pl.Expr, text: pl.Expr, no_play: pl.Expr) -> list[RuleResult | None]:
    return [
        _row_rule(
            df,
            "flags.rush_and_pass",
            7,
            "a play cannot be both rush and pass",
            pl.lit(True),
            _t("rush") & _t("pass"),
            ("rush", "pass", "type.text"),
        ),
        _row_rule(
            df,
            "flags.pass_type_without_pass",
            7,
            "an ESPN pass/interception/sack play type carries pass=True",
            typ.is_in(PASS_TYPES) & ~no_play,
            ~_t("pass"),
            ("pass", "type.text", "penalty_no_play"),
        ),
        _row_rule(
            df,
            "flags.rush_type_without_rush",
            7,
            "an ESPN rush play type carries rush=True",
            typ.is_in(RUSH_TYPES) & ~no_play,
            ~_t("rush"),
            ("rush", "type.text", "penalty_no_play"),
        ),
        _row_rule(
            df,
            "flags.sack_not_pass",
            7,
            "a sack is a pass dropback (pass=True)",
            _t("sack"),
            ~_t("pass"),
            ("sack", "pass", "type.text"),
        ),
        _row_rule(
            df,
            "flags.sack_type_without_sack",
            7,
            "an ESPN Sack play carries sack=True",
            typ == "Sack",
            ~_t("sack"),
            ("sack", "type.text"),
        ),
        _row_rule(
            df,
            "flags.sack_counted_as_pass_attempt",
            7,
            "a sack is not a pass attempt",
            _t("sack"),
            _t("pass_attempt"),
            ("sack", "pass_attempt", "type.text"),
        ),
        _row_rule(
            df,
            "flags.completion_without_attempt",
            7,
            "a completion is a pass attempt",
            _t("completion"),
            ~_t("pass_attempt"),
            ("completion", "pass_attempt", "type.text"),
        ),
        _row_rule(
            df,
            "flags.completion_on_incomplete_text",
            7,
            "a completion's text does not say the pass fell incomplete",
            _t("completion"),
            text.str.replace(REVIEW_TAIL_RE, "").str.contains(r"(?i)pass incomplete|incomplete pass"),
            ("completion", "type.text"),
        ),
        _row_rule(
            df,
            "flags.int_without_pass",
            7,
            "an interception is a pass play",
            _t("int"),
            ~_t("pass"),
            ("int", "pass", "type.text"),
        ),
    ]


def _scoring_and_penalty_flags(
    df: pl.DataFrame, typ: pl.Expr, no_play: pl.Expr, credited_run: pl.Expr, credited_catch: pl.Expr
) -> list[RuleResult | None]:
    return [
        _row_rule(
            df,
            "flags.rush_td_and_pass_td",
            7,
            "a play is at most one of rush_td / pass_td",
            pl.lit(True),
            _t("rush_td") & _t("pass_td"),
            ("rush_td", "pass_td", "type.text"),
        ),
        _row_rule(
            df,
            "flags.offense_td_flag_on_return_td",
            7,
            "an interception/fumble/kick return TD is not a pass_td or rush_td for the offense",
            typ.str.contains(r"(?i)(interception|fumble|punt|kickoff|blocked).*(touchdown|return td)"),
            _t("pass_td") | _t("rush_td"),
            ("pass_td", "rush_td", "type.text"),
        ),
        _row_rule(
            df,
            "flags.no_play_yardage_credited",
            7,
            "a play wiped out by penalty credits no rushing/receiving yards, beyond its credit to the spot of the foul",
            no_play,
            ((c("yds_rushed").fill_null(0) != 0) & ~credited_run)
            | ((c("yds_receiving").fill_null(0) != 0) & ~credited_catch),
            ("penalty_no_play", "yds_rushed", "yds_receiving", "type.text"),
        ),
        _row_rule(
            df,
            "flags.no_play_counted_as_attempt",
            7,
            "a play wiped out by penalty is not a rush/pass attempt",
            no_play,
            _t("pass_attempt") | _t("rush"),
            ("penalty_no_play", "pass_attempt", "rush", "type.text"),
            severity=Severity.WARN,
        ),
    ]


def _kicking_flags(df: pl.DataFrame, typ: pl.Expr, orig: pl.Expr, no_play: pl.Expr) -> list[RuleResult | None]:
    return [
        _row_rule(
            df,
            "flags.fg_type_without_fg_attempt",
            7,
            "an ESPN field-goal play carries fg_attempt=True",
            orig.str.contains(r"(?i)field goal") & ~no_play,
            ~_t("fg_attempt"),
            ("fg_attempt", "type.text", "orig_play_type"),
        ),
        _row_rule(
            df,
            "flags.fg_relabeled_extra_point",
            7,
            "an ESPN field-goal play is not relabeled as an extra point",
            orig.str.contains(r"(?i)field goal"),
            typ.str.contains(r"(?i)extra point"),
            ("fg_attempt", "type.text", "orig_play_type"),
        ),
        _row_rule(
            df,
            "flags.punt_type_without_punt",
            7,
            "an ESPN punt play carries punt=True",
            typ.str.contains(r"(?i)punt") & ~no_play,
            ~_t("punt"),
            ("punt", "type.text"),
        ),
        _row_rule(
            df,
            "flags.kickoff_type_without_kickoff",
            7,
            "an ESPN kickoff play carries kickoff_play=True",
            typ.str.contains(r"(?i)kickoff") & ~no_play,
            ~_t("kickoff_play"),
            ("kickoff_play", "type.text"),
        ),
    ]


# ---------------------------------------------------------------------------
# 8. dropped / duplicated plays
# ---------------------------------------------------------------------------


def raw_plays(summary: dict[str, Any] | None) -> list[dict[str, Any]]:
    """Every play in the summary's drive groups, as the processors read them (all ``drives`` keys).

    Args:
        summary: a raw ESPN summary payload.

    Returns:
        list[dict]: the ``plays[]`` of every drive under every ``drives`` key (``previous``,
        ``current``), in payload order; empty when the summary has no drives.

    Example:
        Count the plays the processor was given::

            from sportsdataverse.nfl import espn_nfl_summary

            summary = espn_nfl_summary(event_id=401671801, return_parsed=False)
            from sportsdataverse.validation.pbp_invariants import raw_plays
            len(raw_plays(summary))

    See Also:
        * :func:`evaluate` -- the rule table this input feeds
    """
    drives = (summary or {}).get("drives") or {}
    groups: list[Any] = []
    for value in drives.values() if isinstance(drives, dict) else [drives]:
        groups += value if isinstance(value, list) else [value]
    plays = []
    for drive in groups:
        if isinstance(drive, dict):
            plays += [p for p in drive.get("plays") or [] if isinstance(p, dict)]
    return plays


def _id_or_none(value: Any) -> str | None:
    return None if value is None else str(value)


def _stale_overtime_filings(summary: dict[str, Any] | None, candidates: set[int], processed: set[int]) -> set[int]:
    """The ``candidates`` the CFB processor drops as a stale overtime filing.

    The same rule as the processor (``cfb_pbp._overtime_refilings``, behind ``_drop_overtime_refilings``), run
    on the raw drives: a filing's rows are excused only while every later snap that witnesses it is in the
    processed frame (``processed``), so a frame that lost the later filing too gets no pass. A missing team or
    drive id stays missing (it never matches). Run the processor's ordering and copy removal first so both
    sides use the same surviving play when ESPN sends textless echoes or adjacent texted copies.
    """
    drives = (summary or {}).get("drives") or {}
    rows = []
    for value in drives.values() if isinstance(drives, dict) else [drives]:
        for drive in value if isinstance(value, list) else [value]:
            if not isinstance(drive, dict):
                continue
            for p in drive.get("plays") or []:
                if not isinstance(p, dict):
                    continue
                start, end = p.get("start") or {}, p.get("end") or {}
                rows.append(
                    {
                        "id": str(p.get("id")),
                        "drive.id": _id_or_none(drive.get("id")),
                        "clock.displayValue": (p.get("clock") or {}).get("displayValue"),
                        "sequenceNumber": p.get("sequenceNumber"),
                        "start.team.id": _id_or_none((start.get("team") or {}).get("id")),
                        "start.down": start.get("down"),
                        "start.distance": start.get("distance"),
                        "start.yardsToEndzone": start.get("yardsToEndzone"),
                        "end.down": end.get("down"),
                        "end.yardsToEndzone": end.get("yardsToEndzone"),
                        "period.number": (p.get("period") or {}).get("number"),
                        "type.text": (p.get("type") or {}).get("text"),
                        "text": p.get("text"),
                        "awayScore": p.get("awayScore"),
                        "homeScore": p.get("homeScore"),
                        "scoringPlay": p.get("scoringPlay"),
                    }
                )
    if not rows:
        return set()
    # imported here: the CFB processor is heavy, and only an unexplained overtime drop needs it
    from sportsdataverse.cfb._play_prep import add_game_clock
    from sportsdataverse.cfb.cfb_pbp import _drop_espn_play_copies, _overtime_refilings, _sort_plays_ot_aware

    # A feed can omit every description, play type or clock. Preserve nullable strings for the processor.
    strings = dict.fromkeys(("text", "type.text", "clock.displayValue"), pl.String)
    raw = pl.DataFrame(rows, infer_schema_length=None, schema_overrides=strings)
    ot = raw.filter(pl.col("period.number").cast(pl.Int32, strict=False) >= 5).with_columns(
        pl.col("id").cast(pl.Int64, strict=False), pl.col("sequenceNumber").cast(pl.Int32, strict=False)
    )
    if ot.is_empty():
        return set()
    ordered = _sort_plays_ot_aware(add_game_clock(ot))
    frame = _drop_espn_play_copies(ordered)
    ids = frame["id"].cast(pl.String).fill_null("").to_list()
    excused: set[str] = set()
    for dropped, witnesses in _overtime_refilings(frame):
        if all(ids[i].isdigit() and int(ids[i]) in processed for i in witnesses):
            excused |= {ids[i] for i in dropped}
    return {c for c in candidates if str(c) in excused}


def _plays(df: pl.DataFrame, summary: dict[str, Any] | None, league: str = "nfl") -> list[RuleResult | None]:
    if "id" not in df.columns:
        return []
    ids = df.get_column("id").cast(pl.Int64)
    dup = df.filter(ids.is_duplicated())
    out: list[RuleResult | None] = [
        RuleResult(
            "plays.duplicate_ids",
            8,
            "processed play ids are unique",
            df.height,
            dup.height,
            _sample(dup, ()),
        )
    ]
    raw = raw_plays(summary)
    if not raw:
        return out
    processed = set(ids.drop_nulls().to_list())
    raw_ids: list[int] = []
    unexplained: list[dict[str, Any]] = []
    seen_text: dict[str, int] = {}
    for p in raw:
        try:
            pid = int(p.get("id"))  # type: ignore[arg-type]
        except (TypeError, ValueError):
            continue
        raw_ids.append(pid)
        text = str(p.get("text") or "")
        typ = str((p.get("type") or {}).get("text") or "")
        prior = seen_text.get(text)
        seen_text[text] = pid
        if pid in processed:
            continue
        if pl.Series([typ]).str.contains(DOCUMENTED_DROP_RE).item():
            continue
        if text and prior is not None:  # the processor's own text-dupe filter
            continue
        unexplained.append(
            {
                "id": pid,
                "type.text": typ,
                "text": text[:_TEXT_CHARS],
                "_ot": (_espn_int((p.get("period") or {}).get("number")) or 0) >= 5,
            }
        )
    # the CFB processor's stale overtime filings; NFLPlayProcess has no such drop
    stale = (
        _stale_overtime_filings(summary, {u["id"] for u in unexplained if u["_ot"]}, processed)
        if league == "cfb" and any(u["_ot"] for u in unexplained)
        else set()
    )
    unexplained = [{k: v for k, v in u.items() if k != "_ot"} for u in unexplained if u["id"] not in stale]
    extra = processed - set(raw_ids)
    out += [
        RuleResult(
            "plays.unexplained_drop",
            8,
            "every raw play survives processing unless it is a documented drop (end of period, coin toss, text dupe,"
            " a CFB stale overtime filing)",
            len(raw_ids),
            len(unexplained),
            unexplained[:_SAMPLE_N],
        ),
        RuleResult(
            "plays.rows_not_in_raw",
            8,
            "every processed play id exists in the raw summary",
            df.height,
            len(extra),
            [{"id": i} for i in sorted(extra)[:_SAMPLE_N]],
        ),
    ]
    return out


# ---------------------------------------------------------------------------
# 9. box score
# ---------------------------------------------------------------------------


def _espn_int(value: Any) -> int | None:
    try:
        return int(float(str(value).replace(",", "")))
    except (TypeError, ValueError):
        return None


def espn_team_stats(summary: dict[str, Any] | None) -> dict[int, dict[str, int | None]]:
    """``{team_id: {pass_yds_net, sack_yds, rush_yds, rush_att, comp, att, sacks}}`` from ESPN's summary box.

    Args:
        summary: a raw ESPN summary payload (``boxscore.teams[].statistics[]``).

    Returns:
        dict[int, dict[str, int | None]]: per team id, the integers read from ESPN's
        ``netPassingYards``, ``rushingYards``, ``rushingAttempts``, ``completionAttempts`` (``comp`` /
        ``att``) and ``sacksYardsLost`` (``sacks`` / ``sack_yds``); a value ESPN leaves blank or
        malformed is ``None``.

    Example:
        ESPN's own team box, keyed by team id::

            from sportsdataverse.nfl import espn_nfl_summary

            summary = espn_nfl_summary(event_id=401671801, return_parsed=False)
            from sportsdataverse.validation.pbp_invariants import espn_team_stats
            espn_team_stats(summary)

    See Also:
        * :func:`evaluate` -- the rule table this input feeds
    """
    out: dict[int, dict[str, int | None]] = {}
    for team in ((summary or {}).get("boxscore") or {}).get("teams") or []:
        try:
            tid = int((team.get("team") or {}).get("id"))  # type: ignore[arg-type]
        except (TypeError, ValueError):
            continue
        stats = {s.get("name"): s.get("displayValue") for s in team.get("statistics") or []}
        comp_att = str(stats.get("completionAttempts") or "")
        parts = [p for p in comp_att.replace("/", "-").split("-") if p != ""]
        sacks = str(stats.get("sacksYardsLost") or "")
        sparts = [p for p in sacks.split("-") if p != ""]
        out[tid] = {
            "pass_yds_net": _espn_int(stats.get("netPassingYards")),
            "rush_yds": _espn_int(stats.get("rushingYards")),
            "rush_att": _espn_int(stats.get("rushingAttempts")),
            "comp": _espn_int(parts[0]) if len(parts) == 2 else None,
            "att": _espn_int(parts[1]) if len(parts) == 2 else None,
            "sacks": _espn_int(sparts[0]) if len(sparts) == 2 else None,
            "sack_yds": _espn_int(sparts[1]) if len(sparts) == 2 else None,
        }
    return out


def _box_play_totals(df: pl.DataFrame, league: str) -> pl.DataFrame:
    live = ~_t("penalty_no_play") if "penalty_no_play" in df.columns else pl.lit(True)
    # the rushes the box counts: CFB's `_ran` (a run ESPN typed "Penalty" too, its yards credited to the spot of the
    # foul, on any row, as create_box_score sums it); NFL's live scrimmage rushes
    if league == "cfb" and "type.text" in df.columns:
        ran = _t("rush") & (_t("scrimmage_play") | (c("type.text") == "Penalty").fill_null(False))
    else:
        ran = live & _t("rush") & _t("scrimmage_play")
    return df.group_by(c("pos_team").cast(pl.Int64)).agg(
        comp=(live & _t("completion") & ~_t("sack")).sum(),
        att=(live & _t("pass_attempt") & ~_t("sack")).sum(),
        sacks=(live & _t("sack")).sum(),
        rush_att=ran.sum(),
        rush_yds=pl.when(ran).then(c("yds_rushed").fill_null(0)).otherwise(0).sum(),
        pass_yds=pl.when(live & _t("pass") & _t("scrimmage_play"))
        .then(c("yds_receiving").fill_null(0))
        .otherwise(0)
        .sum(),
    )


def _advanced_team_rows(box: dict[str, Any] | None) -> dict[int, dict[str, Any]]:
    adv = {}
    for row in (box or {}).get("team") or []:
        try:
            adv[int(row.get("pos_team"))] = row
        except (TypeError, ValueError):
            continue
    return adv


def _espn_passing_and_rush_attempts(e: dict[str, int | None], league: str, sacks: int) -> tuple[int | None, int | None]:
    # NFL: ESPN rushing excludes sacks and netPassingYards is net of sack
    # yardage; NCAA charges sacks (attempts and yards) to rushing.
    if league == "nfl":
        espn_pass_gross = (
            None if e["pass_yds_net"] is None or e["sack_yds"] is None else e["pass_yds_net"] + e["sack_yds"]
        )
        espn_rush_att = e["rush_att"]
    else:
        espn_pass_gross = e["pass_yds_net"]
        espn_rush_att = None if e["rush_att"] is None else e["rush_att"] - sacks
    return espn_pass_gross, espn_rush_att


def _box(
    df: pl.DataFrame, summary: dict[str, Any] | None, box: dict[str, Any] | None, league: str
) -> list[RuleResult | None]:
    espn = espn_team_stats(summary)
    need = (
        "pos_team",
        "pass",
        "rush",
        "scrimmage_play",
        "yds_receiving",
        "yds_rushed",
        "sack",
        "completion",
        "pass_attempt",
    )
    if not espn or not _has(df, *need):
        return []
    agg = _box_play_totals(df, league)
    adv = _advanced_team_rows(box)
    comparisons: dict[str, list[dict[str, Any]]] = {}
    checked: dict[str, int] = {}

    def cmp(rule: str, tid: int, ours: float | None, theirs: float | None) -> None:
        if ours is None or theirs is None:
            return
        checked[rule] = checked.get(rule, 0) + 1
        if abs(float(ours) - float(theirs)) > 0.5:
            comparisons.setdefault(rule, []).append(
                {"team_id": tid, "processor": ours, "espn": theirs, "delta": float(ours) - float(theirs)}
            )

    for row in agg.iter_rows(named=True):
        tid = row["pos_team"]
        e = espn.get(tid)
        if e is None:
            continue
        espn_pass_gross, espn_rush_att = _espn_passing_and_rush_attempts(e, league, row["sacks"])
        cmp("box.plays_pass_yards_vs_espn", tid, row["pass_yds"], espn_pass_gross)
        cmp("box.plays_completions_vs_espn", tid, row["comp"], e["comp"])
        cmp("box.plays_pass_attempts_vs_espn", tid, row["att"], e["att"])
        cmp("box.plays_rush_attempts_vs_espn", tid, row["rush_att"], espn_rush_att)
        if league == "nfl":
            cmp("box.plays_rush_yards_vs_espn", tid, row["rush_yds"], e["rush_yds"])
            cmp("box.plays_sacks_vs_espn", tid, row["sacks"], e["sacks"])
        a = adv.get(tid)
        if a is not None:
            cmp("box.adv_pass_yards_vs_espn", tid, a.get("pass_yards"), espn_pass_gross)
            if league == "nfl":
                cmp("box.adv_rush_yards_vs_espn", tid, a.get("rush_yards"), e["rush_yds"])
            cmp("box.adv_pass_yards_vs_live_plays", tid, a.get("pass_yards"), row["pass_yds"])
            cmp("box.adv_rush_yards_vs_live_plays", tid, a.get("rush_yards"), row["rush_yds"])
    return [
        RuleResult(
            rule,
            9,
            f"team {rule.split('.', 1)[1].replace('_', ' ')} agree (|delta| <= 0.5)",
            n,
            len(comparisons.get(rule, [])),
            comparisons.get(rule, [])[:_SAMPLE_N],
            Severity.WARN,
        )
        for rule, n in checked.items()
    ]


# ---------------------------------------------------------------------------
# 11. play order: period / clock / type identity
# ---------------------------------------------------------------------------


def _order(df: pl.DataFrame) -> list[RuleResult | None]:
    """Period and clock move forward, and every live row carries ESPN's play type."""
    out: list[RuleResult | None] = []
    if _has(df, "period.number"):
        f = df.with_columns(__prev_period=c("period.number").shift(1))
        out.append(
            _row_rule(
                f,
                "period.monotone",
                11,
                "the period never decreases in processor row order",
                c("__prev_period").is_not_null(),
                c("period.number") < c("__prev_period"),
                ("period.number", "__prev_period"),
            )
        )
    if _has(df, "period.number", "clock.displayValue"):
        # "12:34" -> seconds; a malformed clock leaves the row undecidable, not failing
        secs = c("clock.displayValue").str.extract_groups(r"^(\d+):(\d{2})$").struct.rename_fields(["m", "s"])
        f = df.with_columns(
            __secs=secs.struct.field("m").cast(pl.Int32, strict=False) * 60
            + secs.struct.field("s").cast(pl.Int32, strict=False)
        ).with_columns(__prev_secs=c("__secs").shift(1), __prev_period=c("period.number").shift(1))
        out.append(
            _row_rule(
                f,
                "clock.monotone_within_period",
                11,
                "the game clock never runs backwards within a period",
                (c("period.number") == c("__prev_period")) & c("__secs").is_not_null() & c("__prev_secs").is_not_null(),
                c("__secs") > c("__prev_secs"),
                ("period.number", "clock.displayValue", "__prev_secs", "__secs"),
                severity=Severity.WARN,
            )
        )
    live = ~_t("penalty_no_play") if "penalty_no_play" in df.columns else pl.lit(True)
    for rule, col, sev in (
        ("type.null_id", "type.id", Severity.ERROR),
        # ESPN itself emits a null abbreviation on Sack / Pass Incompletion (sources/contract.py)
        ("type.null_abbreviation", "type.abbreviation", Severity.WARN),
    ):
        if col in df.columns:
            out.append(
                _row_rule(
                    df,
                    rule,
                    11,
                    f"every live play carries ESPN's {col}",
                    live,
                    _blank(col),
                    (col,),
                    severity=sev,
                )
            )
    return out


def _next_snap_continuity(df: pl.DataFrame, *, league: str = "nfl") -> list[RuleResult | None]:
    """The end state of a snap is where the next snap starts -- across a drive boundary too.

    :func:`_field_position`'s ``ytg.continuity`` only looks within one drive, so a
    turnover on downs, an interception or a fumble that hands the ball over between two
    consecutive scrimmage rows is never checked. Yards-to-goal is measured from the
    offense. On a possession flip, complement the prior offense's distance unless
    the CFB end spot is already oriented to the receiving team. The absolute yard
    line and end team identify that frame independently of the next distance.
    """
    need = ("start.yardsToEndzone", "end.yardsToEndzone", "start.pos_team.id", "period.number")
    if not _has(df, *need) or not _has(df, "rush", "pass", "type.text"):
        return []
    receiving_frame = pl.lit(False)
    if league == "cfb" and _has(df, "homeTeamId", "awayTeamId", "end.pos_team.id", "end.yardLine"):
        # ESPN yardLine runs from the home goal (0) to the away goal (100).
        # An end team alone isn't evidence: some rows keep the old offense's distance.
        end_team = c("end.pos_team.id").cast(pl.String)
        oriented = (
            pl.when(end_team == c("homeTeamId").cast(pl.String))
            .then(100 - c("end.yardLine"))
            .when(end_team == c("awayTeamId").cast(pl.String))
            .then(c("end.yardLine"))
        )
        receiving_frame = (
            (end_team.shift(1) == c("start.pos_team.id").cast(pl.String))
            & (oriented.shift(1) == c("end.yardsToEndzone").shift(1))
        ).fill_null(False)
    f = (
        df.with_columns(__scrim=_scrimmage())
        .with_columns(
            __prev_scrim=c("__scrim").shift(1),
            __prev_end_ytg=c("end.yardsToEndzone").shift(1),
            __prev_pos=c("start.pos_team.id").shift(1),
            __prev_period=c("period.number").shift(1),
            __prev_score=(_t("scoringPlay") | _t("td_play")).shift(1)
            if _has(df, "scoringPlay", "td_play")
            else pl.lit(False),
        )
        .with_columns(
            __want=pl.when((c("__prev_pos") == c("start.pos_team.id")) | receiving_frame)
            .then(c("__prev_end_ytg"))
            .otherwise(100 - c("__prev_end_ytg"))
        )
    )
    return [
        _row_rule(
            f,
            "ytg.continuity_next_snap",
            2,
            "a scrimmage play starts where the previous scrimmage play ended (adjusted to the next offense)",
            c("__scrim")
            & c("__prev_scrim").fill_null(False)
            & (c("period.number") == c("__prev_period"))
            & ~c("__prev_score").fill_null(False),
            c("__want") != c("start.yardsToEndzone"),
            ("__prev_end_ytg", "__want", "start.yardsToEndzone", "start.pos_team.id"),
            severity=Severity.WARN,
        )
    ]


# ---------------------------------------------------------------------------
# 12. game-level aggregations
# ---------------------------------------------------------------------------


def _aggregations(
    df: pl.DataFrame, summary: dict[str, Any] | None, box: dict[str, Any] | None
) -> list[RuleResult | None]:
    """Per-game totals: team EPA vs the box, kickoffs vs scores, drives vs the feed."""
    out: list[RuleResult | None] = []
    team_box = (box or {}).get("team") or []
    if team_box and _has(df, "pos_team", "EPA", "scrimmage_play"):
        rows = {}
        for r in team_box:
            try:
                rows[int(r["pos_team"])] = r
            except (KeyError, TypeError, ValueError):
                continue
        live = (
            df.filter(_t("scrimmage_play"))
            .group_by("pos_team")
            .agg(pl.col("EPA").cast(pl.Float64).sum().alias("__epa"))
        )
        bad = []
        matched = 0
        for row in live.iter_rows(named=True):
            try:
                tid = int(row["pos_team"])
            except (TypeError, ValueError):
                tid = None
            want = rows.get(tid, {}).get("EPA_overall_off") if tid is not None else None
            if want is None:
                # a renamed box key or a float-origin id ("194.0") used to read as a clean
                # pass; an unreconciled team is the failure this rule exists to catch
                bad.append({"pos_team": row["pos_team"], "plays_EPA": round(float(row["__epa"]), 3), "box_EPA": None})
                continue
            matched += 1
            # the box rounds each team total to 2 dp (Float32 before that)
            if abs(float(row["__epa"]) - float(want)) > 0.05:
                bad.append({"pos_team": tid, "plays_EPA": round(float(row["__epa"]), 3), "box_EPA": float(want)})
        out.append(
            RuleResult(
                "epa.team_sum_matches_box",
                12,
                "the sum of row EPA over a team's scrimmage plays equals its advBoxScore EPA_overall_off",
                matched,
                len(bad),
                bad[:_SAMPLE_N],
            )
        )
    kickoffs = (
        int(df.filter(_t("kickoff_play")).height)
        if _has(df, "kickoff_play", "period.number", "scoring_play", "type.text")
        else 0
    )
    # a feed that emits no kickoff rows at all (ESPN's pre-2010 CFB drives) says nothing
    # about whether the kickoffs it does emit are complete
    if kickoffs:
        # One kickoff opens each half, plus one after every score that restarts play.
        # An overtime score restarts from the 25 and a try (PAT / two-point / defensive
        # conversion) rides the touchdown's kickoff, so neither adds one -- counting them
        # made every overtime game a false positive (cfb 401628439: 11 kickoffs vs 19
        # "expected"; 401858224: 11 vs 16 -- the only two firings on the 105-game sweep).
        halves = 2
        scores = int(
            df.filter(_t("scoring_play") & ~_t("kickoff_play") & (c("period.number") <= 4) & ~_is_try()).height
        )
        expected = scores + halves
        out.append(
            RuleResult(
                "plays.kickoff_count_matches_scores",
                12,
                "kickoffs equal the scores that restart play plus one per half (onside recoveries and "
                "score-ending halves make this approximate)",
                kickoffs,
                int(abs(kickoffs - expected) > max(2, expected // 5)),
                [{"kickoffs": kickoffs, "expected": expected, "scoring_plays": scores}]
                if abs(kickoffs - expected) > max(2, expected // 5)
                else [],
                Severity.WARN,
            )
        )
    feed_drives = [d for d in ((summary or {}).get("drives") or {}).get("previous") or [] if isinstance(d, dict)]
    if feed_drives and "drive.id" in df.columns:
        processed = df.get_column("drive.id").drop_nulls().n_unique()
        out.append(
            RuleResult(
                "drive.count_matches_feed",
                12,
                "the processed frame keeps one drive per drive in the feed",
                len(feed_drives),
                int(processed != len(feed_drives)),
                [{"processed_drives": processed, "feed_drives": len(feed_drives)}]
                if processed != len(feed_drives)
                else [],
                Severity.WARN,
            )
        )
    return out


# ---------------------------------------------------------------------------
# 10. attribution coverage
# ---------------------------------------------------------------------------


def _blank(col: str) -> pl.Expr:
    return c(col).is_null() | (c(col).cast(pl.Utf8).str.strip_chars() == "")


def _attribution(df: pl.DataFrame) -> list[RuleResult | None]:
    live = ~_t("penalty_no_play")
    text = c("text").fill_null("")
    returned_ko = (
        _t("kickoff_play")
        & ~_t("kickoff_tb")
        & ~_t("kickoff_onside")
        & ~_t("kickoff_fair_catch")
        & ~_t("kickoff_oob")
        & ~text.str.contains(r"(?i)touchback|out of bounds|out-of-bounds|fair catch")
    )
    returned_punt = (
        _t("punt")
        & ~_t("punt_tb")
        & ~_t("punt_fair_catch")
        & ~_t("punt_oob")
        & ~_t("punt_downed")
        & ~_t("punt_blocked")
        & ~text.str.contains(r"(?i)touchback|out of bounds|out-of-bounds|fair catch|downed|no return")
    )
    # a returner is only expected where the text describes a return
    returned_ko = returned_ko & text.str.contains(r"(?i)return")
    returned_punt = returned_punt & text.str.contains(r"(?i)return")
    named_sacker = text.str.contains(r"sacked[^.]*\(|(?i)sacked by|(?i)sack by")
    named_kicker = text.str.contains(r"(?i) kicks | kickoff |kickoff by|kicked by")
    specs: tuple[tuple[str, pl.Expr, str, tuple[str, ...]], ...] = (
        ("attr.passer", _t("pass_attempt") & ~_t("sack") & live, "passer_player_name", ("pass_attempt",)),
        ("attr.receiver", _t("completion") & ~_t("sack") & live, "receiver_player_name", ("completion",)),
        ("attr.rusher", _t("rush") & live, "rusher_player_name", ("rush",)),
        ("attr.sacker", _t("sack") & live & named_sacker, "sack_player_name", ("sack",)),
        ("attr.interceptor", _t("int") & live, "interception_player_name", ("int",)),
        ("attr.fg_kicker", _t("fg_attempt") & live, "fg_kicker_player_name", ("fg_attempt",)),
        ("attr.punter", _t("punt") & live, "punter_player_name", ("punt",)),
        ("attr.kickoff_kicker", _t("kickoff_play") & live & named_kicker, "kickoff_player_name", ("kickoff_play",)),
        ("attr.kickoff_returner", returned_ko & live, "kickoff_return_player_name", ("kickoff_play", "kickoff_tb")),
        ("attr.punt_returner", returned_punt & live, "punt_return_player_name", ("punt", "punt_tb", "punt_fair_catch")),
    )
    out: list[RuleResult | None] = []
    for rule, scope, col, cols in specs:
        out.append(
            _row_rule(
                df,
                rule,
                10,
                f"{col} is populated",
                scope,
                _blank(col),
                cols + (col, "penalty_no_play"),
                severity=Severity.INFO,
            )
        )
    return out


# ---------------------------------------------------------------------------
# 13. clock seconds remaining (basketball)
# ---------------------------------------------------------------------------


def _seconds_remaining(df: pl.DataFrame) -> list[RuleResult | None]:
    """A row never ends after it starts, and it ends where the next row of its period starts.

    Every ``start.<scope>_seconds_remaining`` / ``end.<scope>_seconds_remaining`` pair is
    checked (basketball: quarter / period / half / game; a published file spells them
    ``start_<scope>_...``). ``end`` is the next row's ``start`` while the next row is in
    the same period; a period's last row ends at the period's own end, 0:00 on the period
    clock (``quarter`` / ``period``), so its ``end`` is ``start`` less that clock (a
    ``min(end, start)`` clamp leaves it at ``start`` and fails). Rows are read in processor order, by ``game_id`` when the frame
    holds several games (a season file). The pair is the gate a basketball producer runs
    before publishing: one file whose ``end`` is the PREVIOUS row's start fails the second
    rule on most rows and the first on every row the clock moved.
    """
    out: list[RuleResult | None] = []
    period = next((p for p in ("period.number", "period_number", "period") if p in df.columns), None)
    by_game = ["game_id"] if "game_id" in df.columns else []
    for end in df.columns:
        m = re.fullmatch(r"end([._])(\w+)_seconds_remaining", end)
        start = f"start{m[1]}{m[2]}_seconds_remaining" if m else ""
        if not m or start not in df.columns:
            continue
        scope = m[2]
        out.append(
            _row_rule(
                df,
                f"seconds.{scope}_end_not_after_start",
                13,
                f"{scope} seconds remaining at a play's end never exceed those at its start",
                pl.lit(True),
                c(end) > c(start) + _FLOAT32_EPS,
                (start, end),
            )
        )
        if period is None:
            continue
        nxt_start, nxt_period = c(start).shift(-1), c(period).shift(-1)
        if by_game:
            nxt_start, nxt_period = nxt_start.over(by_game), nxt_period.over(by_game)
        f = df.with_columns(__next_start=nxt_start, __same_period=nxt_period == c(period))
        out.append(
            _row_rule(
                f,
                f"seconds.{scope}_end_is_next_start",
                13,
                f"a play's end {scope} seconds equal the next play's start within a period",
                c("__same_period"),
                (c(end) - c("__next_start")).abs() > _FLOAT32_EPS,
                (period, start, end, "__next_start"),
            )
        )
        clock = next(
            (
                f"start{m[1]}{p}_seconds_remaining"
                for p in ("quarter", "period")
                if f"start{m[1]}{p}_seconds_remaining" in df.columns
            ),
            None,
        )
        if clock is None:
            continue
        # the next row is in another period, or there is none (the game's final row): this row
        # ends at its period's 0:00. A null end (a processor leaves the final row open) is
        # undecidable and leaves the denominator.
        out.append(
            _row_rule(
                f,
                f"seconds.{scope}_period_last_row_ends_at_zero",
                13,
                f"a period's last play ends at the period's 0:00 ({scope} seconds: start less the period clock)",
                c("__same_period").fill_null(False) == False,
                (c(end) - (c(start) - c(clock))).abs() > _FLOAT32_EPS,
                (period, clock, start, end),
            )
        )
    return out


# ---------------------------------------------------------------------------
# entry points
# ---------------------------------------------------------------------------


def evaluate(
    plays: pl.DataFrame,
    *,
    summary: dict[str, Any] | None = None,
    box: dict[str, Any] | None = None,
    league: str = "nfl",
) -> list[RuleResult]:
    """Evaluate every applicable invariant on one game's processed plays.

    Args:
        plays: The processor's enriched plays frame (``proc.plays_frame``), in
            processor row order.
        summary: The ESPN summary the game was processed from; enables the
            header-score, WP-result, dropped-play and ESPN box comparisons.
        box: The processor's ``advBoxScore`` dict; enables the team-box rules
            and the ``box.*`` section reconciliations
            (:mod:`sportsdataverse.validation.box_reconcile`).
        league: ``"nfl"`` or ``"cfb"`` -- selects the box-score sack convention, and the CFB processor's
            documented drops (a stale overtime filing).

    Returns:
        One RuleResult per rule whose columns (and optional inputs) are present,
        including rules that did not fire (``n_violations == 0``).

    Example:
        Every rule that fired on a processed game::

            from sportsdataverse.nfl import NFLPlayProcess

            proc = NFLPlayProcess(gameId=401671801)
            proc.espn_nfl_pbp()
            game = proc.run_processing_pipeline()
            from sportsdataverse.validation.pbp_invariants import evaluate
            results = evaluate(proc.plays_frame, summary=proc.json, box=game.get("advBoxScore"))
            [r for r in results if r.n_violations]

    See Also:
        * :func:`~sportsdataverse.validation.validate_game` -- the per-game gate over these results
        * :func:`run` -- the same results as offline-harness findings
    """
    groups: list[RuleResult | None] = []
    groups += _timeouts(plays)
    groups += _field_position(plays)
    groups += _score(plays, summary)
    groups += _possession(plays)
    groups += _down_distance(plays)
    groups += _ep_wp(plays, summary)
    if league == "cfb":
        groups += _cfb_accounting(plays, summary)
    groups += _flags(plays)
    groups += _plays(plays, summary, league)
    groups += _box(plays, summary, box, league)
    groups += _attribution(plays)
    groups += _order(plays)
    groups += _next_snap_continuity(plays, league=league)
    groups += _seconds_remaining(plays)
    groups += _aggregations(plays, summary, box)
    groups += evaluate_box(plays, box, league)
    return [r for r in groups if r is not None]


def run(
    dataset: str,
    frame: pl.DataFrame,
    ctx: CheckContext,
    *,
    summary: dict[str, Any] | None = None,
    box: dict[str, Any] | None = None,
) -> list[Finding]:
    """Harness wrapper: one Finding per fired rule (INFO coverage rules included).

    Args:
        dataset: Dataset identifier recorded on each finding.
        frame: One game's processed plays frame.
        ctx: Check context; ``ctx.domain`` (``nfl`` / ``cfb``) selects the league.
        summary: Optional ESPN summary for the header / raw / box comparisons.
        box: Optional processor ``advBoxScore``.

    Returns:
        Findings whose ``metric`` is the violation count and whose locator
        carries the rule, invariant group and denominator.

    Example:
        Harness findings for a processed game::

            from sportsdataverse.nfl import NFLPlayProcess

            proc = NFLPlayProcess(gameId=401671801)
            proc.espn_nfl_pbp()
            game = proc.run_processing_pipeline()
            from sportsdataverse.validation.findings import CheckContext
            from sportsdataverse.validation.pbp_invariants import run
            run("pbp", proc.plays_frame, CheckContext(domain="nfl", dataset="pbp", schema={}))

    See Also:
        * :func:`evaluate` -- the rule results these findings are built from
    """
    findings = []
    for r in evaluate(frame, summary=summary, box=box, league=ctx.domain):
        if not r.n_violations:
            continue
        findings.append(
            Finding(
                "pbp_invariants",
                r.severity,
                ctx.domain,
                dataset,
                f"{r.rule}: {r.n_violations}/{r.n_checked} violate -- {r.description}",
                locator={"rule": r.rule, "invariant": r.invariant, "n_checked": r.n_checked},
                metric=float(r.n_violations),
                needs_judgment=r.severity is not Severity.ERROR,
                sample=r.samples,
            )
        )
    return findings
