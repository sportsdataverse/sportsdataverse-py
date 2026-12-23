"""The play-text form table: one shape for every league and source.

A *form* is a play text with its names, teams and numbers replaced by slots. An adapter for one
league and source hands this module two frames and gets back the form table and its coverage:

* ``plays``: ``row_id``, ``league``, ``source`` (whose text it is), ``producer`` (the code or dataset that
  parsed it: ``sdv-py@<sha>``, ``cfbfastR-cfb-data``), ``season``, ``era`` (a run of seasons with one
  feed wording), ``game_id``, ``play_id``, ``source_type`` (the provider's own play type), ``text``,
  ``form``, ``events`` (list of names from ``EVENTS``);
* ``facts``: ``row_id``, ``fact``, ``role`` (``event`` or ``detail``), ``says`` (what the text states),
  ``reads`` (what the parser recorded, null when it recorded nothing). Values are strings.

Expectations come from the text only. A fact the parser records without support in the text is a
lead, not an error: leave it out of ``facts``. A play the officials wiped out carries only the facts
that still hold.

Nothing is pooled across sources or producers, and a form passes only if every season and era of it
does: ``failing`` names the ones that do not, ``unproven`` the ones with too little to go on (a wrong
play, but fewer than ``MIN_BAD``, or fewer than ``MIN_CHECKED`` checked plays). Unproven is not a pass:
a form with no failing season or era but an unproven one has the status ``unproven``, never
``read_right``. Check more games there. A form under ``RIGHT_FLOOR`` over all its plays keeps its failing
status even when no single season has ``MIN_BAD`` wrong plays (``failing`` is then empty): one play, read
wrong, is a known misread.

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

STATUS = ("read_right", "read_partly", "misread", "not_read", "not_checked", "nothing_to_read")  # of a play
FORM_STATUS = (*STATUS, "unproven")  # of a form: ``read_right`` is proven in every season and era it occurs in
RIGHT_FLOOR = 0.99  # a form is read right when at least this share of its checked plays is
MIN_BAD = 2  # one bad play does not fail a season or an era; two do, however few plays there are
MIN_CHECKED = 20  # fewer checked plays than this prove nothing about a season or an era
CELL = ("league", "source", "producer")  # never pooled
_FAILING = ("misread", "not_read", "read_partly")  # tie-break order for a form's status

TABLE_COLUMNS = (
    *CELL, "form", "events", "status", "failing", "unproven", "plays", "games", "first_season", "last_season",
    "source_types", "checked", "read_right", "read_partly", "misread", "not_read", "problems", "examples",
)  # fmt: skip


def grade_plays(plays: pl.DataFrame, facts: pl.DataFrame) -> pl.DataFrame:
    """One status per play: ``plays`` plus ``status`` and ``problems`` (the facts that failed)."""
    unknown = sorted(set(plays["events"].explode(empty_as_null=False).drop_nulls().unique()) - set(EVENTS))
    if unknown:
        raise ValueError(f"events not in EVENTS: {unknown}")
    if plays["row_id"].n_unique() != plays.height:
        raise ValueError("plays.row_id is not unique")
    if holes := [c for c in (*CELL, "season", "era", "form") if plays[c].null_count()]:
        raise ValueError(f"plays has null {holes}: every play belongs to one cell")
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
    # words that no event covers are "not_checked", never "nothing_to_read": only a blank text says nothing
    admin_only = (pl.col("events").list.set_difference(sorted(NOTHING_TO_READ)).list.len() == 0) & (
        (pl.col("events").list.len() > 0) | (pl.col("text") == "")
    )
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
    """One row per (league, source, producer, form), most plays first. Examples show failing plays first."""
    counts = [(pl.col("status") == s).sum().alias(s) for s in ("read_right", *_FAILING)]
    passing = pl.col("status") == "read_right"
    key = [*CELL, "form"]
    n_checked = pl.col("right") + pl.col("bad")
    under = pl.col("right") < RIGHT_FLOOR * n_checked
    fails = under & (pl.col("bad") >= MIN_BAD)
    cells = (
        pl.concat(
            [
                graded.filter(pl.col("status") != "nothing_to_read")
                .group_by(*key, pl.col(c).cast(pl.String).alias("cell"))
                .agg(passing.sum().alias("right"), pl.col("status").is_in(_FAILING).sum().alias("bad"))
                for c in ("era", "season")
            ]
        )
        .group_by(key)
        .agg(
            pl.col("cell").filter(fails).unique().sort().alias("failing"),
            pl.col("cell").filter(~fails & (under | (n_checked < MIN_CHECKED))).unique().sort().alias("unproven"),
        )
    )
    out = graded.group_by(key).agg(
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
        .when((pl.col("read_right") >= RIGHT_FLOOR * checked) & (pl.col("failing").list.len() == 0))
        .then(pl.when(pl.col("unproven").list.len() == 0).then(pl.lit("read_right")).otherwise(pl.lit("unproven")))
    )
    for s in _FAILING:
        status = status.when(pl.col(s) == worst).then(pl.lit(s))
    return (
        out.join(cells, on=key, how="left")
        .with_columns(pl.col("failing", "unproven").fill_null([]))
        .with_columns(checked.alias("checked"), status.alias("status"))
        .select(TABLE_COLUMNS)
        .sort("plays", *key, descending=[True] + [False] * len(key))
    )


def coverage(graded: pl.DataFrame, by: tuple[str, ...] = CELL) -> pl.DataFrame:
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


def grid(cov: pl.DataFrame, seasons: list[int], missing: dict[tuple[str, str, int | None], str]) -> pl.DataFrame:
    """Season by (source, producer) for one league, no blank cell. ``cov`` is ``coverage(graded, (*CELL, "season"))``.

    ``note`` is empty for a proven cell and ``unproven`` for one with fewer than ``MIN_CHECKED`` checked plays.
    ``missing`` maps (source, producer, season) to ``no data`` or ``not tested: <reason>``; season None
    covers every season of that pair. A cell that has neither plays nor an entry raises.
    """
    have = {(r["source"], r["producer"], r["season"]): r for r in cov.iter_rows(named=True)}
    pairs = sorted({k[:2] for k in have} | {k[:2] for k in missing})
    rows = []
    for season in seasons:
        for source, producer in pairs:
            r = have.get((source, producer, season))
            why = missing.get((source, producer, season), missing.get((source, producer, None)))
            if r is None and not (why == "no data" or (why or "").startswith("not tested: ")):
                raise ValueError(f"blank cell: {source}, {producer}, {season}: {why!r}")
            note = why if r is None else "" if r["checked"] >= MIN_CHECKED else "unproven"
            values = {c: r[c] if r else None for c in ("games", "plays", "checked_pct", "right_pct")}
            rows.append({"season": season, "source": source, "producer": producer, "note": note, **values})
    return pl.DataFrame(rows, infer_schema_length=None)


def _selftest() -> None:
    text = ["A rush for 3", "A rush for 3", "A rush, fumbled", "A rush for 3", "Timeout X", "Mystery"]
    events = [["rush"], ["rush"], ["rush", "fumble"], ["rush"], ["timeout"], []]
    plays = pl.DataFrame(
        {
            "row_id": list(range(6)),
            "league": ["cfb"] * 6,
            "source": ["espn"] * 6,
            "producer": ["fresh"] * 6,
            "season": [2024] * 6,
            "era": ["2014-24"] * 6,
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
    # one right and one wrong: the form is misread although no season has two, and its example is the play that failed
    assert t["r"]["status"] == "misread" and t["r"]["examples"][0]["problems"] == ["yards: says 3, reads 8"], t["r"]
    assert [t[f]["status"] for f in ("rf", "r2", "t", "m")] == want[2:], t
    c = coverage(g).row(0, named=True)
    assert (c["to_read"], c["checked"], c["checked_pct"], c["right_pct"]) == (5, 4, 80.0, 25.0), c
    # 1,000 right plays in one era hide 5 wrong ones in another when pooled (99.5%); the form must fail and
    # say where. The second producer read the same plays right, and must not be blamed for the first.
    n = [(2024, "2014-24", "3", "fresh")] * 1000 + [(2005, "2005-06", "8", "fresh")] * 5
    n += [(2005, "2005-06", "3", "release")] * 5
    p2 = pl.DataFrame(
        [(i, "cfb", "espn", prod, s, e, i, i, "Rush", "t", "r", ["rush"]) for i, (s, e, _, prod) in enumerate(n)],
        schema=plays.schema,
        orient="row",
    )
    f2 = pl.DataFrame(
        [(i, "yards", "detail", "3", reads) for i, (_, _, reads, _) in enumerate(n)], schema=facts.schema, orient="row"
    )
    g2 = grade_plays(p2, f2)
    t2 = {r["producer"]: r for r in form_table(g2).iter_rows(named=True)}
    assert t2["fresh"]["status"] == "misread" and t2["fresh"]["failing"] == ["2005", "2005-06"], t2["fresh"]
    assert t2["release"]["status"] == "unproven" and t2["release"]["failing"] == [], t2["release"]

    # one wrong play of one, or of three, is under the threshold: not failing, and not a pass either
    for bad, right in ((1, 0), (1, 2), (0, 3)):
        m = [(2024, "2014-24", "3", "fresh")] * 1000 + [(2005, "2005-06", "8", "fresh")] * bad
        m += [(2005, "2005-06", "3", "fresh")] * right
        g3 = p2.head(1000 + bad + right).with_columns(
            pl.Series("season", [x[0] for x in m]), pl.Series("era", [x[1] for x in m]), producer=pl.lit("fresh")
        )
        f3 = f2.head(len(m)).with_columns(pl.Series("reads", [x[2] for x in m]))
        r3 = form_table(grade_plays(g3, f3)).row(0, named=True)
        assert (r3["failing"], r3["unproven"]) == ([], ["2005", "2005-06"]), (bad, right, r3)
        assert r3["status"] == "unproven", (bad, right, r3)
    # the same form without the 2005 plays is proven wherever it occurs
    proven = form_table(g2.filter((pl.col("season") == 2024) & (pl.col("producer") == "fresh"))).row(0, named=True)
    assert (proven["status"], proven["unproven"]) == ("read_right", []), proven
    assert {r["status"] for t_ in (t, t2) for r in t_.values()} <= set(FORM_STATUS)

    cov = coverage(g2, (*CELL, "season"))
    cells = grid(cov, [2005, 2024], {("espn", "release", 2024): "no data"})
    assert cells.height == 4 and cells.filter(pl.col("note") == "no data")["season"].to_list() == [2024], cells
    try:
        grid(cov, [2005, 2024], {})
    except ValueError as e:
        assert "blank cell" in str(e)
    else:
        raise AssertionError("a blank cell must raise")
    print("self-test ok")


if __name__ == "__main__":
    if "--self-test" in sys.argv:
        _selftest()
    else:
        raise SystemExit(__doc__)
