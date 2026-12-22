"""The play-text form table: one shape for every league and source.

A *form* is a play text with its names, teams and numbers replaced by slots. An adapter for one
league and source hands this module two frames and gets back the form table and its coverage:

* ``plays``: ``row_id``, ``league``, ``source``, ``season``, ``game_id``, ``play_id``, ``source_type``
  (the provider's own play type), ``text``, ``form``, ``events`` (list of names from ``EVENTS``);
* ``facts``: ``row_id``, ``fact``, ``role`` (``event`` or ``detail``), ``says`` (what the text states),
  ``reads`` (what the parser recorded, null when it recorded nothing). Values are strings.

Expectations come from the text only. A fact the parser records without support in the text is a
lead, not an error: leave it out of ``facts``. A play the officials wiped out carries only the facts
that still hold.

    python tools/play_text_audit/form_table.py --self-test
"""

from __future__ import annotations

import sys

import polars as pl

# Canonical event name -> the sports that use it. One play carries every event its text states.
_ALL = ("football", "basketball", "hockey", "baseball")
EVENTS: dict[str, tuple[str, ...]] = {
    # game structure and administration: nothing for a parser to credit
    "period_start": _ALL, "period_end": _ALL, "game_end": _ALL, "timeout": _ALL, "review": _ALL,
    "injury": _ALL, "substitution": _ALL, "ejection": _ALL, "stoppage": _ALL, "clock_note": _ALL,
    # shared by more than one sport
    "penalty": ("football", "hockey"), "foul": ("basketball",), "violation": ("basketball", "baseball"),
    "steal": ("basketball",), "block": ("football", "basketball", "hockey"),
    "turnover": ("basketball",), "goal": ("hockey",), "score": _ALL,
    # football
    "kickoff": ("football",), "punt": ("football",), "field_goal": ("football",), "extra_point": ("football",),
    "two_point_try": ("football",), "rush": ("football",), "kneel": ("football",), "spike": ("football",),
    "pass_complete": ("football",), "pass_incomplete": ("football",), "pass": ("football",),
    "interception": ("football",), "sack": ("football",), "fumble": ("football",), "muff": ("football",),
    "fumble_recovery": ("football",), "lateral": ("football",), "return": ("football",),
    "touchdown": ("football",), "safety": ("football",), "turnover_on_downs": ("football",),
    # basketball
    "jump_ball": ("basketball",), "field_goal_attempt": ("basketball",), "free_throw": ("basketball",),
    "rebound": ("basketball",), "assist": ("basketball",),
    # hockey
    "faceoff": ("hockey",), "shot_on_goal": ("hockey",), "missed_shot": ("hockey",), "blocked_shot": ("hockey",),
    "hit": ("hockey",), "giveaway": ("hockey",), "takeaway": ("hockey",), "goalie_change": ("hockey",),
    "shootout_attempt": ("hockey",), "penalty_shot": ("hockey",),
    # baseball and softball
    "pitch": ("baseball",), "single": ("baseball",), "double": ("baseball",), "triple": ("baseball",),
    "home_run": ("baseball",), "walk": ("baseball",), "hit_by_pitch": ("baseball",), "strikeout": ("baseball",),
    "field_out": ("baseball",), "force_out": ("baseball",), "double_play": ("baseball",), "triple_play": ("baseball",),
    "fielders_choice": ("baseball",), "reached_on_error": ("baseball",), "sacrifice": ("baseball",),
    "interference": ("baseball",), "stolen_base": ("baseball",), "caught_stealing": ("baseball",),
    "pickoff": ("baseball",), "wild_pitch": ("baseball",), "passed_ball": ("baseball",), "balk": ("baseball",),
    "runner_advance": ("baseball",), "run_scored": ("baseball",),
}  # fmt: skip
NOTHING_TO_READ = {
    "period_start", "period_end", "game_end", "timeout", "review", "injury", "substitution", "ejection",
    "stoppage", "clock_note",
}  # fmt: skip

STATUS = ("read_right", "read_partly", "misread", "not_read", "not_checked", "nothing_to_read")
RIGHT_FLOOR = 0.99  # a form is read right when at least this share of its checked plays is
_FAILING = ("misread", "not_read", "read_partly")  # tie-break order for a form's status

TABLE_COLUMNS = (
    "league", "source", "form", "events", "status", "plays", "games", "first_season", "last_season",
    "source_types", "checked", "read_right", "read_partly", "misread", "not_read", "problems", "examples",
)  # fmt: skip


def grade_plays(plays: pl.DataFrame, facts: pl.DataFrame) -> pl.DataFrame:
    """One status per play: ``plays`` plus ``status`` and ``problems`` (the facts that failed)."""
    unknown = sorted(set(plays["events"].explode(empty_as_null=False).drop_nulls().unique()) - set(EVENTS))
    if unknown:
        raise ValueError(f"events not in EVENTS: {unknown}")
    if plays["row_id"].n_unique() != plays.height:
        raise ValueError("plays.row_id is not unique")
    if plays.schema["row_id"] != facts.schema["row_id"]:
        raise ValueError(f"row_id dtypes differ: {plays.schema['row_id']} vs {facts.schema['row_id']}")
    missing = pl.col("reads").is_null()
    wrong = (pl.col("reads") != pl.col("says")).fill_null(False)
    is_event = pl.col("role") == "event"
    per_play = facts.group_by("row_id").agg(
        wrong.any().alias("_wrong"),
        (missing | wrong).any().alias("_bad"),
        # the text states an event and the parser recorded none of them
        (is_event.any() & (~is_event | missing).all()).alias("_no_event"),
        pl.when(wrong)
        .then(pl.format("{}: says {}, reads {}", "fact", "says", "reads"))
        .when(missing)
        .then(pl.format("{}: says {}, reads nothing", "fact", "says"))
        .drop_nulls()
        .alias("problems"),
    )
    admin_only = pl.col("events").list.set_difference(sorted(NOTHING_TO_READ)).list.len() == 0
    return (
        plays.join(per_play, on="row_id", how="left", maintain_order="left")
        .with_columns(
            pl.when(pl.col("_bad").is_null() & admin_only)
            .then(pl.lit("nothing_to_read"))
            .when(pl.col("_bad").is_null())
            .then(pl.lit("not_checked"))
            .when(pl.col("_wrong"))
            .then(pl.lit("misread"))
            .when(pl.col("_no_event"))
            .then(pl.lit("not_read"))
            .when(pl.col("_bad"))
            .then(pl.lit("read_partly"))
            .otherwise(pl.lit("read_right"))
            .alias("status")
        )
        .drop("_wrong", "_bad", "_no_event")
    )


def form_table(graded: pl.DataFrame, examples: int = 2) -> pl.DataFrame:
    """One row per (league, source, form), most plays first. Examples show failing plays first."""
    counts = [(pl.col("status") == s).sum().alias(s) for s in ("read_right", *_FAILING)]
    passing = pl.col("status") == "read_right"
    out = graded.group_by("league", "source", "form").agg(
        pl.col("events").first(),
        pl.len().alias("plays"),
        pl.col("game_id").n_unique().alias("games"),
        pl.col("season").min().alias("first_season"),
        pl.col("season").max().alias("last_season"),
        pl.col("source_type").drop_nulls().unique().sort().alias("source_types"),
        *counts,
        (pl.col("status") == "nothing_to_read").all().alias("_admin"),
        pl.col("problems").explode(empty_as_null=False).drop_nulls().value_counts(sort=True).head(3).alias("problems"),
        pl.struct("season", "game_id", "play_id", "text", "status", "problems")
        .sort_by(passing, "season", "game_id", "play_id")
        .head(examples)
        .alias("examples"),
    )
    checked = pl.sum_horizontal("read_right", *_FAILING)
    worst = pl.max_horizontal(*_FAILING)
    status = (
        pl.when(pl.col("_admin"))
        .then(pl.lit("nothing_to_read"))
        .when(checked == 0)
        .then(pl.lit("not_checked"))
        .when(pl.col("read_right") >= RIGHT_FLOOR * checked)
        .then(pl.lit("read_right"))
    )
    for s in _FAILING:
        status = status.when(pl.col(s) == worst).then(pl.lit(s))
    return (
        out.with_columns(checked.alias("checked"), status.alias("status"))
        .select(TABLE_COLUMNS)
        .sort("plays", "league", "source", "form", descending=[True, False, False, False])
    )


def coverage(graded: pl.DataFrame, by: tuple[str, ...] = ("league", "source")) -> pl.DataFrame:
    """How much of a league's text is read. Counted in plays, never in forms.

    ``to_read`` leaves out the plays with nothing to read. ``checked_pct`` is the share of those any
    check covers, ``right_pct`` the share of the checked plays read right. Quote the two together: a
    high ``right_pct`` over a low ``checked_pct`` says little.
    """
    to_read = pl.col("plays") - pl.col("nothing_to_read")
    checked = to_read - pl.col("not_checked")
    return (
        graded.group_by(*by)
        .agg(
            pl.len().alias("plays"),
            pl.col("game_id").n_unique().alias("games"),
            pl.col("form").n_unique().alias("forms"),
            *[(pl.col("status") == s).sum().cast(pl.Int64).alias(s) for s in STATUS],
        )
        .with_columns(pl.col("plays").cast(pl.Int64))
        .with_columns(
            to_read.alias("to_read"),
            checked.alias("checked"),
            pl.when(to_read > 0).then(100 * checked / to_read).round(2).alias("checked_pct"),
            pl.when(checked > 0).then(100 * pl.col("read_right") / checked).round(2).alias("right_pct"),
        )
        .sort(*by)
    )


def _selftest() -> None:
    text = ["A rush for 3", "A rush for 3", "A rush, fumbled", "A rush for 3", "Timeout X", "Mystery"]
    events = [["rush"], ["rush"], ["rush", "fumble"], ["rush"], ["timeout"], ["score"]]
    plays = pl.DataFrame(
        {
            "row_id": list(range(6)),
            "league": ["cfb"] * 6,
            "source": ["espn"] * 6,
            "season": [2024] * 6,
            "game_id": [1] * 6,
            "play_id": list(range(6)),
            "source_type": ["Rush"] * 6,
            "text": text,
            "form": ["r", "r", "rf", "r2", "t", "m"],
            "events": events,
        }
    )
    facts = pl.DataFrame(
        [
            (0, "event", "event", "rush", "rush"),
            (0, "yards", "detail", "3", "3"),
            (1, "event", "event", "rush", "rush"),
            (1, "yards", "detail", "3", "8"),
            (2, "event", "event", "rush", "rush"),
            (2, "fumble", "event", "fumble", None),
            (3, "event", "event", "rush", None),
            (3, "yards", "detail", "3", None),
        ],
        schema=["row_id", "fact", "role", "says", "reads"],
        orient="row",
    )
    g = grade_plays(plays, facts)
    want = ["read_right", "misread", "read_partly", "not_read", "nothing_to_read", "not_checked"]
    assert g["status"].to_list() == want, g["status"].to_list()
    t = {r["form"]: r for r in form_table(g).iter_rows(named=True)}
    # one right and one wrong: the form is misread, and its example is the play that failed
    assert t["r"]["status"] == "misread" and t["r"]["examples"][0]["problems"] == ["yards: says 3, reads 8"], t["r"]
    assert [t[f]["status"] for f in ("rf", "r2", "t", "m")] == want[2:], t
    c = coverage(g).row(0, named=True)
    assert (c["to_read"], c["checked"], c["checked_pct"], c["right_pct"]) == (5, 4, 80.0, 25.0), c
    print("self-test ok")


if __name__ == "__main__":
    if "--self-test" in sys.argv:
        _selftest()
    else:
        raise SystemExit(__doc__)
