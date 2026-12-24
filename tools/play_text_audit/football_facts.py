"""Stage 5 of the play-text audit: grade every football form with the league-neutral form table.

The football adapter for ``form_table.py``. It turns the clause tags and the reads in ``diff.py`` into
``plays`` and ``facts``, adds the player each text names, and writes the graded forms and the coverage.
What a text says comes from its words; what was read comes from the parser's columns in
``parser.parquet``.

    python tools/play_text_audit/football_facts.py --data <data dir> --producer sdv-py@<sha>

Writes ``forms.parquet``, ``coverage.parquet`` (by season) and ``graded.parquet`` into the data dir.
"""

from __future__ import annotations

import argparse
import os
import sys

import polars as pl

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import diff as DF  # noqa: E402
import form_table as FT  # noqa: E402

# clause tag -> shared event name. Tags that are not here (tackle, breakup, spot, gain) are details.
TAG_EVENTS = {
    **{t: t for t in (
        "timeout", "penalty", "kickoff", "punt", "field_goal", "extra_point", "sack", "interception",
        "pass_incomplete", "pass_complete", "pass", "rush", "kneel", "spike", "fumble", "muff", "return", "lateral",
        "touchdown", "safety", "review", "injury", "turnover_on_downs",
    )},
    "end_period": "period_end", "clock": "clock_note", "two_point": "two_point_try",
    "recovered": "fumble_recovery", "blocked": "block",
}  # fmt: skip
# field in diff.FLAGS -> event name. The play's own action; the rest of FLAGS are details of one.
ACTIONS = {
    "kickoff": "kickoff", "punt": "punt", "field_goal": "field_goal", "extra_point": "extra_point", "sack": "sack",
    "interception": "interception", "rush": "rush", "pass_attempt": "pass", "penalty": "penalty",
}  # fmt: skip
OUTCOMES = {"fumble": "fumble", "touchdown": "touchdown", "safety": "safety", "kneel": "kneel"}

_W = r"[A-Z][\w.'’\-]+"
_SUFFIX = r"(?:Jr\.?|Sr\.?|II|III|IV|V)"
_CAPS = r"[A-Z][A-Z.'’\-]+"
# stats.ncaa.org writes the surname first: "Rose III, Larry", "Corral,Matt", "Vander Zee,Reece", "ST. BROWN, AMON"
_SURNAME_FIRST = (
    rf"(?:{_W}(?:,? {_SUFFIX})?, ?|{_CAPS} {_CAPS}, |(?:[A-Za-z]\w* )?{_W}(?: {_W})?,)(?:{_W}(?: {_SUFFIX})?|[A-Z]\b)"
)
NAME = rf"({_SURNAME_FIRST}|{_W}(?: {_W}){{1,3}}|[A-Z][A-Za-z]?\.{_W}(?:,? (?:Jr\.|Sr\.|II|III|IV))?)"  # "Reid Forrest", "R.Forrest"
LEAD = r"^(?:\([^)]*\) ?|\d{1,2}:\d{2} |\[[A-Z]+\] |(?:No Huddle-Shotgun|No Huddle|Shotgun|Pistol) |#\d{1,2} |(?:SHOT|NHSG|NH|SG|NOA|WILD), )*"
TEAM_TAG = r"(?: \([^)]*\))?"
# role -> (who the text names, parser column, expectation)
NAMES = {
    "passer": (LEAD + NAME + TEAM_TAG + r" (?:pass|sacked)\b", "passer_player_name", "exp_pass_attempt"),
    "rusher": (LEAD + NAME + TEAM_TAG + r" (?:rush|run|scrambles?)\b", "rusher_player_name", "exp_rush"),
    "receiver": (
        r"\bcomplete(?: (?:short|deep|left|right|middle))* to (?:#\d{1,2} )?" + NAME,
        "receiver_player_name",
        "exp_completion",
    ),
    "punter": (LEAD + NAME + TEAM_TAG + r" punt\b", "punter_player_name", "exp_punt"),
    "kicker": (LEAD + NAME + TEAM_TAG + r" kickoff\b", "kickoff_player_name", "exp_kickoff"),
}
NOT_A_PERSON = (
    r"(?i)^(?:team|no huddle|shotgun|pistol|(?:shot|nhsg|nh|sg|noa|wild),)"  # "NHSG, Rosen": the formation, a lone surname
    # "pass complete to Baker, PENALTY ..." is no surname-first name
    r"|, ?(?:qb|penalty|touchdown|clock|timeout|time|fumbled?|tackled|out|end|first|no|kick|td|safety)\b"
)


def _words(name: pl.Expr) -> pl.Expr:
    # "Colón" and "Colon" are one name: split the accent off the letter, then drop it
    words = (
        pl.when(name.str.contains(rf", ?{_SUFFIX}$"))
        .then(name)
        .otherwise(name.str.replace(r"^([^,]+(?:, (?:(?:Jr|Sr)\.?|II|III|IV))?), ?([^,]+)$", "$2 $1"))
        .str.normalize("NFKD")
        .str.replace_all(r"\p{M}", "")
        .str.to_lowercase()
        .str.replace_all(r"[^\w. \-]", "")
        .str.replace_all(r"[.\-]", " ")
    )
    return words.str.strip_chars().str.replace(r"\s+(?:jr|sr|ii|iii|iv|v)$", "").str.split(" ")


def same_person(says: pl.Expr, reads: pl.Expr, player_id: pl.Expr) -> pl.Expr:
    """Does the parser's name belong to the player the text names?

    A name with a player id came from ESPN's own participants, which use the roster's current name: a
    nickname ("Nathaniel Dell", "Tank Dell"), a married or doubled surname. One shared word is enough
    there. A name without an id was cut from the text, so its first initial and last word must match.
    """
    a, b = _words(says), _words(reads)
    shared = a.list.filter(pl.element().str.len_chars() > 2)
    exact = (a.list.first().str.slice(0, 1) == b.list.first().str.slice(0, 1)) & (a.list.last() == b.list.last())
    return exact | (player_id.is_not_null() & (shared.list.set_intersection(b).list.len() > 0))


def events_expr() -> pl.Expr:
    """Events of a form, from ``np_tags`` (what the play did) and the kinds (is there a penalty clause)."""
    ev = pl.concat_list(
        [
            pl.when(pl.col("np_tags").list.contains(t)).then(pl.lit(e))
            for t, e in TAG_EVENTS.items()
            if t not in ("penalty", "pass")
        ]
        + [
            pl.when(pl.col("kinds").list.contains("penalty")).then(pl.lit("penalty")),
            # a bare "pass" says no result; with one, the result is the event
            pl.when(
                pl.col("np_tags").list.contains("pass")
                & ~pl.any_horizontal(
                    [
                        pl.col("np_tags").list.contains(x)
                        for x in ("pass_complete", "pass_incomplete", "interception", "sack", "two_point")
                    ]
                )
            ).then(pl.lit("pass")),
        ]
    )
    return ev.list.drop_nulls().list.unique(maintain_order=True)


def facts(d: pl.DataFrame, disputed: bool = False) -> pl.DataFrame:
    """Every fact the texts of ``d`` state, with the parser's read. One row per fact per play.

    ``disputed`` returns only the names on which ESPN's text and ESPN's participants differ.
    """
    # "NO PLAY", or a run and its score "nullified by penalty": only the penalty stands
    wiped = pl.col("exp_penalty_no_play").fill_null(False) | pl.col("text").str.contains(
        r"(?i)\bnullified by penalty\b"
    )
    # "TOUCHDOWN, clock 00:31 ... PENALTY VAN False Start ... NO PLAY": the replayed snap is the try, not the score
    on_try = pl.col("text").str.contains(r"(?is)\btouchdown, clock\b.*\bno play\b") & ~pl.col("text").str.contains(
        r"(?i)\bnullified by penalty\b"
    )
    wiped = wiped & ~on_try
    # college scoring books a grounded throw as a sack, whatever the text calls it
    grounded = pl.col("text").str.contains(r"(?i)\bintentional grounding\b")
    got = {f: pl.col(col).fill_null(False) for f, (_, col) in DF.FLAGS.items()}
    exp = {f: pl.col(f"exp_{f}").fill_null(False) for f in DF.FLAGS}
    # the action the parser recorded that the text does not state: a miss next to it is a misread
    instead = pl.coalesce([pl.when(got[f] & ~exp[f]).then(pl.lit(e)) for f, e in ACTIONS.items()])
    out = []

    def add(rows: pl.Expr, fact: str, role: str, says: pl.Expr, reads: pl.Expr) -> None:
        out.append(
            d.filter(rows).select(
                "row_id",
                pl.lit(fact).alias("fact"),
                pl.lit(role).alias("role"),
                says.cast(pl.String).alias("says"),
                reads.cast(pl.String).alias("reads"),
            )
        )

    # a producer that does not carry a field cannot be graded on it (extract.py fills a missing column with null)
    carried = {c for c in d.columns if d[c].null_count() < d.height}
    for f in (f for f in DF.FLAGS if DF.FLAGS[f][1] in carried):
        rows = exp[f] if f in DF.STANDS_ON_NULLIFIED else exp[f] & ~wiped
        if f == "pass_attempt":
            rows = rows & ~grounded
        elif f == "penalty_no_play":
            rows = rows & ~on_try
        if f in ACTIONS:
            e = pl.lit(ACTIONS[f])
            add(rows, f, "event", e, pl.when(got[f]).then(e).otherwise(instead))
        else:
            says = pl.lit(OUTCOMES.get(f, "yes"))
            add(rows, f, "event" if f in OUTCOMES else "detail", says, pl.when(got[f]).then(says))
    for f, (_, _, gate) in ((f, y) for f, y in DF.YARDS.items() if y[1] in carried):
        says = DF.text_yards(f)
        if f == "yds_penalty":
            says = pl.when(says <= 50).then(says)  # "penalty 84 yard illegal block": no foul is worth that
        add(pl.col(gate).fill_null(False) & ~wiped & says.is_not_null(), f, "detail", says, DF.parser_yards(f))
    for f, (rx, col, gate) in ((f, n) for f, n in NAMES.items() if n[1] in carried):
        says, reads = pl.col("text").str.extract(rx, 1), pl.col(col)
        pid = pl.col(col.replace("_name", "_id"))
        same = same_person(says, reads, pid)
        rows = pl.col(gate).fill_null(False) & ~wiped & says.is_not_null() & ~says.str.contains(NOT_A_PERSON)
        # A name with an id is ESPN's own participant. Where it is someone else than its text names, ESPN
        # disagrees with itself and the parser read it right; main() counts those plays apart.
        if not disputed:
            rows = rows & (same | pid.is_null() | reads.is_null())
        else:
            rows = rows & pid.is_not_null() & reads.is_not_null() & ~same
        add(rows, f, "detail", says, pl.when(same).then(says).otherwise(reads))
    if disputed:
        out = [x for x in out if x["fact"].first() in NAMES]
    return pl.concat(out) if out else d.select("row_id").clear()


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--data", required=True)
    ap.add_argument("--producer", required=True, help="who parsed it: sdv-py@<sha>, cfbfastR-cfb-data")
    ap.add_argument("--league", default="cfb")
    ap.add_argument("--source", default="espn", help="whose text it is")
    a = ap.parse_args(argv)

    clauses = pl.read_parquet(os.path.join(a.data, "clauses.parquet"))
    exp = DF.form_expectations(clauses).join(
        DF.form_tags(clauses).select("form", events_expr().alias("events")), "form"
    )
    plays = pl.scan_parquet(os.path.join(a.data, "plays.parquet"))
    parser = pl.scan_parquet(os.path.join(a.data, "parser.parquet"))
    graded, disputed = [], []
    for season in plays.select("season").unique().collect()["season"].sort():
        d = plays.filter(pl.col("season") == season).collect().join(exp, on="form", how="left")
        d = d.join(parser.filter(pl.col("row_id").is_between(d["row_id"].min(), d["row_id"].max())).collect(), "row_id")
        base = d.select(
            "row_id",
            pl.lit(a.league).alias("league"),
            pl.lit(a.source).alias("source"),
            pl.lit(a.producer).alias("producer"),
            "season",
            "era",
            "game_id",
            "play_id",
            pl.col("orig_play_type").alias("source_type"),
            "text",
            "form",
            "events",
        )
        # the pipeline skips a game with too few or too many rows and leaves its flags null: nothing was read
        # there, so its plays are not checked rather than wrong
        read = d.filter(pl.col("rush").is_not_null())
        graded.append(FT.grade_plays(base, facts(read)))
        disputed.append(
            facts(read, disputed=True).join(d.select("row_id", "season", "game_id", "play_id", "text"), "row_id")
        )
    g = pl.concat(graded)
    g.write_parquet(os.path.join(a.data, "graded.parquet"))
    forms = FT.form_table(g)
    forms.write_parquet(os.path.join(a.data, "forms.parquet"))
    FT.coverage(g, (*FT.CELL, "season")).write_parquet(os.path.join(a.data, "coverage.parquet"))
    dis = pl.concat([x for x in disputed if x.width > 5] or disputed[:1])
    dis.write_parquet(os.path.join(a.data, "disputed_names.parquet"))
    print(f"{dis.height:,} names where ESPN's participants and ESPN's text differ (not graded)")
    c = FT.coverage(g).row(0, named=True)
    print(
        f"{c['games']:,} games, {c['plays']:,} plays, {c['forms']:,} forms; "
        f"{c['checked_pct']}% of plays with something to read are checked, {c['right_pct']}% of those read right"
    )
    print(forms.group_by("status").agg(pl.len().alias("forms"), pl.col("plays").sum()).sort("plays", descending=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
