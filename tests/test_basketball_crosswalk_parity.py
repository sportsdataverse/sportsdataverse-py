"""Parity gate for the basketball crosswalk port (design section 9.3).

The golden fixtures under ``tests/fixtures/crosswalk_basketball/`` are the R
producers' **committed outputs** -- the ``<lg>/crosswalk/parquet/*.parquet``
files published by ``hoopR-mbb-data``, ``hoopR-nba-data``,
``wehoop-wbb-data`` and ``wehoop-wnba-data`` for the 2026 season. They are
copied unmodified; provenance lives in that directory's ``README.md``.

**How the gate works.** The live providers drift daily, so re-running the
network builders can never reproduce a fixed R output. Instead each test
*reconstructs the provider input frames out of the golden output itself* --
the golden carries every source-side field it consumed (``espn_*``, ``fox_*``,
``bart_*``, ``kp_*``, ``nba_*``, ``wnba_*``) -- feeds them to the ported pure
assembler, and asserts the assembler reproduces the golden **exactly**: every
join key, every ``match_method``, every ``*_match_confidence``, in the R
column order and dtypes. A 97%-right crosswalk fails.

What this does and does not cover:

* Covered completely -- the normalizers, all five alias tables, the greedy
  blocked matcher's assignment order, the Jaro-Winkler scores (compared to
  ~1e-9), the ``match_method`` case ladders, column order and dtypes. The two
  schedule crosswalks are a *complete* reconstruction: both the ESPN and the
  Torvik/Stats side survive in the golden as ``espn_only`` / ``bart_only`` /
  ``stats_only`` rows, so nothing is lost.
* Not covered -- provider rows that never matched anything are absent from an
  ESPN-anchored golden, so the team and player tests cannot prove a *negative*
  (that an unmatched row stayed unmatched because the key genuinely differs
  rather than because the candidate was missing). They do prove every match
  happened for the right reason, since a mistranscribed alias would misalign
  the key and drop the row.
* ``espn_birth_date`` is not published in the player goldens, so the NBA/WNBA
  DOB tiebreak is exercised only through the jersey tiebreak that precedes it.

**Where the golden is wrong.** The MBB team golden's ``bart_*`` columns are
all-null -- the R builder swallowed a Torvik outage in a ``tryCatch`` the day
it was frozen. Reconstruction-from-golden therefore hands the MBB assembler an
empty Torvik frame, which cannot distinguish a working join from a broken one.
:func:`test_mbb_team_crosswalk_joins_torvik_where_the_golden_froze_an_outage`
feeds the committed Torvik capture instead and pins the corrected output; the
golden is not the authority on that column.

**Where the golden is stale.** The golden predates hoopR's ``mbb_team_names``
columns (:data:`~sportsdataverse.mbb.mbb_crosswalk.NAME_COLUMNS`) and its
dict-derived alias fixes, so it has no name columns and leaves St. Thomas and
LSU New Orleans without a KenPom match. The MBB golden tests drop the name
columns; :func:`test_mbb_team_crosswalk_matches_the_hoopr_assembler` compares
against ``mbb_team_crosswalk_assembled_2026.parquet`` instead -- hoopR's own
assembler run on the same inputs, every column included.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse.mbb import mbb_crosswalk
from sportsdataverse.nba import nba_crosswalk
from sportsdataverse.wbb import wbb_crosswalk
from sportsdataverse.wnba import wnba_crosswalk

FUZZY_FLOOR = 0.92
# Unmatched rows whose best *rejected* score the ESPN-anchored golden cannot
# carry (the losing provider players are not published). Measured, not chosen.
UNRECOVERABLE = {"wbb": 27, "mbb": 27, "wnba": 0, "nba": 149}
# ESPN MBB teams the committed Torvik capture (and the bundled KenPom
# directory) both carry, of 362. Measured, not chosen.
BART_JOINED = 361
# ESPN MBB teams the golden's KenPom columns matched (the golden predates the
# dict-derived St. Thomas / New Orleans aliases). Measured, not chosen.
GOLDEN_KP_JOINED = 359
# The rows the alias fix joins and the golden froze unjoined.
NEWLY_JOINED = {2900: "St. Thomas", 2443: "New Orleans"}
NAMES = mbb_crosswalk.NAME_COLUMNS
FIXTURES = Path(__file__).parent / "fixtures" / "crosswalk_basketball"
SEASON = 2026


def golden(name: str) -> pl.DataFrame:
    """Load a committed R-producer crosswalk output."""
    path = FIXTURES / f"{name}_crosswalk_{SEASON}.parquet"
    if not path.exists():  # pragma: no cover - fixtures are committed
        pytest.skip(f"missing golden fixture {path.name}")
    return pl.read_parquet(path)


def same(got: pl.DataFrame, want: pl.DataFrame, keys: list[str]) -> None:
    """Assert row-level equality after sorting both sides on ``keys``."""
    assert got.columns == want.columns, f"column order drift: {got.columns} != {want.columns}"
    assert got.height == want.height, f"row-count drift: {got.height} != {want.height}"
    assert_frame_equal(
        got.sort(keys, nulls_last=True),
        want.sort(keys, nulls_last=True),
        check_row_order=True,
        check_dtypes=True,
        check_exact=False,
        rel_tol=1e-9,
        abs_tol=1e-12,
    )


def same_players(got: pl.DataFrame, want: pl.DataFrame, keys: list[str]) -> int:
    """Player-crosswalk equality, isolating the one unreconstructable column.

    Every column including ``match_method`` must be exact. ``match_confidence``
    must also be exact on every row that matched. On an **unmatched** row, R
    stores the best *rejected* Jaro-Winkler score -- computed against provider
    players who matched nobody, and those players appear nowhere in an
    ESPN-anchored golden, so the reconstruction cannot supply them. With a
    reduced candidate pool the assembler may legitimately score a different
    leftover or none at all; what must still hold on both sides is that the
    row is genuinely unmatched, i.e. neither score reaches
    :data:`FUZZY_FLOOR`. Each caller then pins the exact count, so a change in
    how many rows land here is itself a failure.

    Returns:
        The number of unmatched rows whose rejected-best score the fixture
        cannot carry.
    """
    assert got.columns == want.columns, f"column order drift: {got.columns} != {want.columns}"
    assert got.height == want.height, f"row-count drift: {got.height} != {want.height}"
    g = got.sort(keys, nulls_last=True)
    w = want.sort(keys, nulls_last=True)

    others = [c for c in w.columns if c != "match_confidence"]
    assert_frame_equal(g.select(others), w.select(others), check_row_order=True, check_dtypes=True)

    matched = w["match_method"] != "unmatched"
    assert_frame_equal(
        g.filter(matched).select("match_confidence"),
        w.filter(matched).select("match_confidence"),
        check_exact=False,
        rel_tol=1e-9,
        abs_tol=1e-12,
    )

    unrecoverable = 0
    for mine, theirs in zip(
        g.filter(~matched)["match_confidence"].to_list(), w.filter(~matched)["match_confidence"].to_list(), strict=True
    ):
        if mine == theirs:
            continue
        # On an unmatched row the score describes the best *rejected*
        # candidate, so it is a function of the provider players who matched
        # nobody -- rows an ESPN-anchored golden never publishes. With a
        # reduced pool the assembler may legitimately score a different
        # leftover, or none at all. What must still hold on both sides is that
        # the row is genuinely unmatched: neither score reaches the floor.
        assert mine is None or mine < FUZZY_FLOOR, f"rejected score reached the floor: {mine}"
        assert theirs is None or theirs < FUZZY_FLOOR, f"golden rejected score reached the floor: {theirs}"
        unrecoverable += 1
    return unrecoverable


def espn_from(g: pl.DataFrame) -> pl.DataFrame:
    """Rebuild the ESPN team directory the R builder consumed."""
    out = g.unique(subset=["espn_team_id"], keep="first", maintain_order=True).select(
        pl.col("espn_team_id").alias("team_id"),
        pl.col("espn_abbreviation").alias("abbreviation"),
        pl.col("espn_display_name").alias("display_name"),
        pl.col("espn_short_name").alias("short_name"),
        pl.col("espn_location").alias("team"),
        pl.col("espn_mascot").alias("mascot"),
    )
    if "espn_conference" in g.columns:
        out = out.with_columns(
            g.unique(subset=["espn_team_id"], keep="first", maintain_order=True)["espn_conference"].alias(
                "conference_name"
            )
        )
    return out


def distinct_where(g: pl.DataFrame, flag: str, mapping: dict[str, str]) -> pl.DataFrame:
    """Rebuild one provider's frame from the matched rows of a golden."""
    return (
        g.filter(pl.col(flag).is_not_null())
        .select([pl.col(src).alias(dst) for src, dst in mapping.items()])
        .unique(keep="first", maintain_order=True)
    )


# ---------------------------------------------------------------------------
# Team crosswalks
# ---------------------------------------------------------------------------


def test_wbb_team_crosswalk_parity() -> None:
    want = golden("wbb_team")
    got = wbb_crosswalk._assemble_team_crosswalk(
        espn_from(want),
        distinct_where(
            want,
            "fox_team_id",
            {"fox_team_id": "fox_team_id", "fox_team_name": "fox_team_name", "fox_section": "fox_section"},
        ),
        distinct_where(want, "bart_team", {"bart_team": "team", "bart_conf": "conf"}),
        SEASON,
    )
    same(got, want, ["espn_team_id"])


def test_wbb_explicit_empty_directories_keep_the_espn_anchor(monkeypatch) -> None:
    want = golden("wbb_team")
    monkeypatch.setattr(wbb_crosswalk, "espn_team_directory", lambda *a, **kw: espn_from(want))

    def unexpected_fetch(*args, **kwargs):
        pytest.fail("explicit empty directories must skip the provider")

    monkeypatch.setattr(wbb_crosswalk, "fox_season_teams", unexpected_fetch)
    monkeypatch.setattr(wbb_crosswalk, "torvik_teams", unexpected_fetch)
    teams = wbb_crosswalk.wbb_team_crosswalk(SEASON, fox=pl.DataFrame(), bart=pl.DataFrame())
    assert teams["espn_team_id"].to_list() == want["espn_team_id"].to_list()
    assert (teams["match_method"] == "espn_only").all()


def test_mbb_team_crosswalk_parity() -> None:
    want = golden("mbb_team")
    got = mbb_crosswalk._assemble_team_crosswalk(
        espn_from(want),
        distinct_where(
            want,
            "fox_team_id",
            {"fox_team_id": "fox_team_id", "fox_team_name": "fox_team_name", "fox_section": "fox_section"},
        ),
        distinct_where(want, "bart_team", {"bart_team": "team", "bart_conf": "conf"}),
        distinct_where(want, "kp_team", {"kp_team": "Team", "kp_conf": "Conf"}),
        SEASON,
    )
    same(got.drop(NAMES), want, ["espn_team_id"])


def test_mbb_team_crosswalk_matches_the_hoopr_assembler() -> None:
    """R and Python agree on every column, the name columns included.

    ``mbb_team_crosswalk_assembled_2026.parquet`` is hoopR's
    ``.bb_assemble_team_crosswalk_mbb()`` (with ``hoopR::mbb_team_names``) run
    on inputs rebuilt from the golden the same way as here: the golden's ESPN
    directory and matched Fox rows, the committed Torvik capture and the 2026
    KenPom directory (provenance in the fixture README). Unlike the golden, it
    carries :data:`~sportsdataverse.mbb.mbb_crosswalk.NAME_COLUMNS` and the
    dict-derived aliases, so it pins both exactly.
    """
    want = pl.read_parquet(FIXTURES / f"mbb_team_crosswalk_assembled_{SEASON}.parquet")
    golden_frame = golden("mbb_team")
    got = mbb_crosswalk._assemble_team_crosswalk(
        espn_from(golden_frame),
        distinct_where(
            golden_frame,
            "fox_team_id",
            {"fox_team_id": "fox_team_id", "fox_team_name": "fox_team_name", "fox_section": "fox_section"},
        ),
        pl.read_parquet(FIXTURES / f"mbb_torvik_teams_{SEASON}.parquet"),
        mbb_crosswalk._kenpom_teams(SEASON),
        SEASON,
    )
    same(got, want, ["espn_team_id"])
    for column in NAMES:
        assert got.schema[column] == pl.Utf8
        assert not got.filter(pl.col(column) == "").height, f"{column} has empty strings, not nulls"
    # Only West Florida (Division I from 2026-27) is missing an NCAA name.
    assert got.filter(pl.col("ncaa_team").is_null())["espn_location"].to_list() == ["West Florida"]


def test_ambiguous_team_keys_are_reported_without_changing_provider_order(caplog):
    # Both Belmont and UCLA are Bruins in the 2026 ESPN capture.
    teams = golden("mbb_team").filter(pl.col("espn_mascot") == "Bruins")
    assert set(teams["espn_team_id"]) == {2057, 26}
    kept = mbb_crosswalk._unique_directory(teams, "espn_mascot", "espn_team_id")
    assert kept.equals(teams.head(1))
    assert "1 ambiguous espn_mascot keys" in caplog.text
    caplog.clear()
    mbb_crosswalk._unique_directory(pl.concat([teams, teams]), "espn_location", "espn_team_id")
    assert "ambiguous" not in caplog.text


def test_mbb_team_directory_preserves_order_with_duplicate_provider_rows(monkeypatch) -> None:
    """Repeated provider rows cannot fan out the public team table or drop unmatched IDs."""
    espn = espn_from(golden("mbb_team"))
    monkeypatch.setattr(mbb_crosswalk, "espn_team_directory", lambda *args, **kwargs: espn)
    torvik = pl.read_parquet(FIXTURES / f"mbb_torvik_teams_{SEASON}.parquet")
    kenpom = mbb_crosswalk._kenpom_teams(SEASON)
    got = mbb_crosswalk.mbb_team_crosswalk(
        SEASON, fox=pl.DataFrame(), bart=pl.concat([torvik, torvik]), kenpom=pl.concat([kenpom, kenpom])
    )
    assert got["espn_team_id"].to_list() == espn["team_id"].cast(pl.Int32).to_list()
    assert got["fox_team_id"].null_count() == got.height
    assert got["bart_team"].null_count() == got["kp_team"].null_count() == 1


def test_mbb_st_thomas_joins_fox_torvik_and_kenpom() -> None:
    """ESPN's current "St. Thomas" joins all three sources (no stale alias in the way)."""
    espn = pl.DataFrame(
        {
            "team_id": [2900],
            "abbreviation": ["STMN"],
            "display_name": ["St. Thomas Tommies"],
            "short_name": ["St Thomas"],
            "team": ["St. Thomas"],
            "mascot": ["Tommies"],
        }
    )
    fox = pl.DataFrame(
        {"fox_team_id": ["573"], "fox_team_name": ["St. Thomas Tommies"], "fox_section": ["Summit League"]}
    )
    out = mbb_crosswalk._assemble_team_crosswalk(
        espn,
        fox,
        pl.DataFrame({"team": ["St. Thomas"], "conf": ["Sum"]}),
        pl.DataFrame({"Team": ["St. Thomas"], "Conf": ["Sum"]}),
        SEASON,
    )
    assert out.select("fox_team_id", "bart_team", "kp_team", "match_method").row(0) == (
        "573",
        "St. Thomas",
        "St. Thomas",
        "fox+bart+kp",
    )


def test_mbb_team_names_bundle_is_keyed_on_espn_team_id() -> None:
    """The bundled name table: unique Int32 ids, string names, nulls not ``""``."""
    names = mbb_crosswalk._team_names()
    assert names.columns == ["espn_team_id", "kp_team", *NAMES]
    assert names.schema["espn_team_id"] == pl.Int32
    assert names["espn_team_id"].is_unique().all()
    assert names["espn_team_id"].null_count() == 0
    assert names.height == 368
    row = {r["kp_team"]: r for r in names.iter_rows(named=True)}
    assert row["Abilene Christian"]["sref_slug"] == "abilene-christian"
    assert row["Arkansas Pine Bluff"]["ncaa_team"] == "Ark.-Pine Bluff"
    assert row["IU Indy"]["espn_team_id"] == 85
    assert row["IU Indy"]["ncaa_team"] == "IUPUI"
    assert row["Le Moyne"]["sref_slug"] is None
    # The dict's 247 name for UT Rio Grande Valley is another school's ("UTSA").
    assert row["UT Rio Grande Valley"]["team_247"] is None


def test_mbb_team_crosswalk_bundled_kenpom_reproduces_the_golden() -> None:
    """The **bundled** KenPom directory is the R producer's KenPom input.

    :func:`test_mbb_team_crosswalk_parity` reconstructs KenPom out of the
    golden, so it proves the matcher but says nothing about
    ``sportsdataverse/mbb/data/kp_team_info.csv`` -- a stale or wrong bundle
    would sail through it. This feeds the real bundled directory instead
    (hoopR's ``teams_links``, filtered to the season by
    :func:`~sportsdataverse.mbb.mbb_crosswalk._kenpom_teams`) and asserts the
    assembler still reproduces the golden exactly, ``kp_team`` / ``kp_conf`` /
    ``kp_match_confidence`` / ``match_method`` included.

    Torvik is passed in empty on purpose: the 2026 golden's ``bart_*`` columns
    are all-null because the R builder's ``torvik_ratings()`` call returned
    nothing the day it was frozen (it is wrapped in
    ``tryCatch(torvik_ratings(year = season), error = function(e) NULL)``),
    so an empty frame is what reproduces that golden. It is not a claim that
    Torvik is unavailable -- see
    :func:`test_mbb_team_crosswalk_joins_torvik_where_the_golden_froze_an_outage`,
    which feeds the real captured Torvik directory and is what pins the
    *correct* behavior. This test deliberately does not.
    """
    want = golden("mbb_team")
    got = mbb_crosswalk._assemble_team_crosswalk(
        espn_from(want),
        distinct_where(
            want,
            "fox_team_id",
            {"fox_team_id": "fox_team_id", "fox_team_name": "fox_team_name", "fox_section": "fox_section"},
        ),
        pl.DataFrame(),
        mbb_crosswalk._kenpom_teams(SEASON),
        SEASON,
    ).drop(NAMES)
    # The golden predates the St. Thomas / New Orleans aliases: those two rows
    # join KenPom now and are null in the golden. Pin both sides, then require
    # every other row to match exactly.
    fixed = pl.col("espn_team_id").is_in(list(NEWLY_JOINED))
    assert want.filter(fixed)["kp_team"].is_null().all()
    assert dict(got.filter(fixed).select("espn_team_id", "kp_team").iter_rows()) == NEWLY_JOINED
    same(got.filter(~fixed), want.filter(~fixed), ["espn_team_id"])
    assert want["kp_team"].is_not_null().sum() == GOLDEN_KP_JOINED
    assert got["kp_team"].is_not_null().sum() == GOLDEN_KP_JOINED + len(NEWLY_JOINED)


def test_mbb_team_crosswalk_joins_torvik_where_the_golden_froze_an_outage() -> None:
    """Python populating ``bart_*`` is the PASSING state, not a parity break.

    The 2026 MBB golden's ``bart_*`` columns are all-null and its
    ``match_method`` reads ``fox+kp``, because the R builder wraps its Torvik
    fetch in ``tryCatch(torvik_ratings(year = season), error = function(e)
    NULL)`` (``hoopR/R/mbb_crosswalk.R:346-347``) and that fetch failed the day
    the fixture was frozen. The golden therefore records a **transient
    upstream outage, not intended behavior** -- reproducing it would be a
    regression. The Python builder has no such swallow (a Torvik failure
    raises ``CrosswalkSourceError``), so it joins Torvik for real.

    Every other test in this file reconstructs the provider inputs out of the
    golden, which for MBB Torvik yields an empty frame -- so none of them can
    tell a working Torvik join from a broken one. This one feeds the committed
    Torvik capture (``mbb_torvik_teams_2026.parquet``, provenance in the
    fixture README) and pins the divergence in both directions: the golden's
    defect and Python's corrected output.
    """
    want = golden("mbb_team")
    bart = pl.read_parquet(FIXTURES / f"mbb_torvik_teams_{SEASON}.parquet")

    # The golden's recorded defect -- every Torvik-sourced column, not just
    # ``bart_team``: a partially populated golden is no longer a clean record
    # of the outage and must not be used as the reference. If a re-capture ever
    # fixes it, this fails and the whole test should collapse back into the
    # plain parity gate.
    for column in ("bart_team", "bart_conf", "bart_match_confidence"):
        assert want[column].is_null().all(), f"{column} is not all-null in the frozen golden"
    assert want.filter(pl.col("match_method") == "fox+kp").height == GOLDEN_KP_JOINED

    got = mbb_crosswalk._assemble_team_crosswalk(
        espn_from(want),
        distinct_where(
            want,
            "fox_team_id",
            {"fox_team_id": "fox_team_id", "fox_team_name": "fox_team_name", "fox_section": "fox_section"},
        ),
        bart,
        mbb_crosswalk._kenpom_teams(SEASON),
        SEASON,
    ).drop(NAMES)

    # Floor on the populated rate + Torvik's participation in match_method.
    # Measured against the committed capture, not chosen.
    assert got["bart_team"].is_not_null().sum() == BART_JOINED
    assert got["bart_conf"].is_not_null().sum() == BART_JOINED
    assert got["bart_match_confidence"].is_not_null().sum() == BART_JOINED
    # St. Thomas has no Fox row here: the golden, which the Fox input is
    # rebuilt from, froze it unmatched. So it is the one bart+kp row.
    assert got.filter(pl.col("match_method") == "fox+bart+kp").height == BART_JOINED - 1
    assert got.filter(pl.col("match_method") == "bart+kp")["espn_location"].to_list() == ["St. Thomas"]
    assert got.filter(pl.col("match_method") == "fox+kp").height == 0
    # The one ESPN team Torvik's directory genuinely does not carry (Division I
    # from 2026-27).
    assert got.filter(pl.col("bart_team").is_null())["espn_location"].to_list() == ["West Florida"]

    # ...and nothing else moved: strip Torvik back out and, outside the two
    # rows the alias fix joins (see the bundled-KenPom test), the golden
    # returns, column order, dtypes and every other match_method included.
    fixed = pl.col("espn_team_id").is_in(list(NEWLY_JOINED))
    got, want = got.filter(~fixed), want.filter(~fixed)
    diverging = ["bart_team", "bart_conf", "bart_match_confidence", "match_method"]
    same(got.drop(diverging), want.drop(diverging), ["espn_team_id"])
    assert (
        got.sort("espn_team_id")["match_method"].str.replace("+bart", "", literal=True).to_list()
        == want.sort("espn_team_id")["match_method"].to_list()
    )


def test_kenpom_teams_has_no_rows_for_an_unbundled_season() -> None:
    """Out-of-range seasons get nothing, NOT the newest capture R falls back to.

    ``mbb_crosswalk.R:349-354`` substitutes ``max(kp_yrs)``, which stamped the
    newest season's conferences on any season the bundle lacks.
    """
    kp27 = mbb_crosswalk._kenpom_teams(2027)
    assert kp27.height == 365
    # A season-specific value, so a 2027 lookup that returned 2026's rows (also 365) fails:
    # Abilene Christian moved from the WAC (2026) to the UAC (2027).
    assert kp27.filter(pl.col("Team") == "Abilene Christian")["Conf"].to_list() == ["UAC"]
    assert mbb_crosswalk._kenpom_teams(2026).filter(pl.col("Team") == "Abilene Christian")["Conf"].to_list() == ["WAC"]
    assert mbb_crosswalk._kenpom_teams(2026).height == 365
    assert mbb_crosswalk._kenpom_teams(2002).height == 327
    assert mbb_crosswalk._kenpom_teams(1999).height == 0
    assert mbb_crosswalk._kenpom_teams(2030).height == 0


def test_wnba_team_crosswalk_parity() -> None:
    want = golden("wnba_team")
    got = wnba_crosswalk._assemble_team_crosswalk(
        espn_from(want),
        distinct_where(
            want,
            "wnba_team_id",
            {
                "wnba_team_id": "wnba_team_id",
                "wnba_team_tricode": "wnba_team_tricode",
                "wnba_team_name": "wnba_team_name",
                "wnba_team_city": "wnba_team_city",
                "wnba_team_slug": "wnba_team_slug",
            },
        ),
        distinct_where(want, "fox_team_id", {"fox_team_id": "fox_team_id", "fox_team_name": "fox_team_name"}),
        SEASON,
    )
    same(got, want, ["espn_team_id", "wnba_team_id"])


def test_nba_team_crosswalk_parity() -> None:
    # The R golden predates the computed Yahoo team id (nba.t.{espn id}, the 30
    # franchises, 2014+); every other column must still match it exactly.
    want = golden("nba_team").with_columns(
        pl.when(pl.col("espn_team_id").is_between(1, 30))
        .then(pl.lit("nba.t.") + pl.col("espn_team_id").cast(pl.Utf8))
        .otherwise(pl.lit(None, dtype=pl.Utf8))
        .alias("yahoo_team_id")
    )
    got = nba_crosswalk._assemble_team_crosswalk(
        espn_from(want),
        distinct_where(
            want,
            "nba_team_id",
            {
                "espn_team_id": "espn_team_id",
                "nba_team_id": "nba_team_id",
                "nba_team_abbreviation": "nba_team_abbreviation",
                "nba_team_name": "nba_team_name",
                "nba_team_city": "nba_team_city",
                "nba_team_slug": "nba_team_slug",
                "nba_conference": "nba_conference",
                "nba_division": "nba_division",
            },
        ),
        distinct_where(want, "fox_team_id", {"fox_team_id": "fox_team_id", "fox_team_name": "fox_team_name"}),
        SEASON,
    )
    same(got, want, ["espn_team_id", "nba_team_id"])


# ---------------------------------------------------------------------------
# Player crosswalks
# ---------------------------------------------------------------------------

_ESPN_PLAYER = {
    "espn_team_id": "espn_team_id",
    "team_abbreviation": "team_abbreviation",
    "espn_athlete_id": "espn_athlete_id",
    "espn_full_name": "espn_full_name",
    "espn_jersey": "espn_jersey",
    "espn_position": "espn_position",
}
_FOX_PLAYER = {
    "espn_team_id": "espn_team_id",
    "fox_athlete_id": "fox_athlete_id",
    "fox_player": "fox_player",
    "fox_jersey": "fox_jersey",
    "fox_position_group": "fox_position_group",
}


def _player_espn_fox(want: pl.DataFrame, assemble, **kwargs) -> pl.DataFrame:
    frames = []
    for (team_id,), block in want.group_by(["espn_team_id"], maintain_order=True):
        espn = block.select([pl.col(src).alias(dst) for src, dst in _ESPN_PLAYER.items()])
        fox = distinct_where(block, "fox_athlete_id", _FOX_PLAYER)
        frames.append(assemble(espn, fox, SEASON, **kwargs))
        assert team_id is not None
    return pl.concat(frames, how="diagonal_relaxed")


def test_wbb_player_crosswalk_parity() -> None:
    from sportsdataverse._common_crosswalk_basketball import assemble_player_espn_fox

    want = golden("wbb_player")
    got = _player_espn_fox(want, assemble_player_espn_fox)
    lost = same_players(got, want, ["espn_team_id", "espn_athlete_id"])
    assert lost == UNRECOVERABLE["wbb"], f"unreconstructable rejected-best rows moved: {lost}"


def test_mbb_player_crosswalk_parity() -> None:
    from sportsdataverse._common_crosswalk_basketball import assemble_player_espn_fox

    want = golden("mbb_player")
    got = _player_espn_fox(want, assemble_player_espn_fox, exact_tiebreak=True)
    lost = same_players(got, want, ["espn_team_id", "espn_athlete_id"])
    assert lost == UNRECOVERABLE["mbb"], f"unreconstructable rejected-best rows moved: {lost}"


def _player_espn_stats_fox(want: pl.DataFrame, prefix: str, *, exact_tiebreak: bool) -> pl.DataFrame:
    from sportsdataverse._common_crosswalk_basketball import assemble_player_espn_stats_fox

    stats_map = {
        "espn_team_id": "espn_team_id",
        f"{prefix}_player_id": f"{prefix}_player_id",
        f"{prefix}_player_name": f"{prefix}_player_name",
        f"{prefix}_jersey_num": f"{prefix}_jersey_num",
        f"{prefix}_position": f"{prefix}_position",
    }
    frames = []
    for _, block in want.group_by(["espn_team_id"], maintain_order=True):
        espn = block.select([pl.col(src).alias(dst) for src, dst in _ESPN_PLAYER.items()]).with_columns(
            pl.lit(None, dtype=pl.Utf8).alias("espn_birth_date")
        )
        stats = distinct_where(block, f"{prefix}_player_id", stats_map).with_columns(
            pl.lit(None, dtype=pl.Utf8).alias(f"{prefix}_birth_date")
        )
        fox = distinct_where(block, "fox_athlete_id", _FOX_PLAYER)
        frames.append(assemble_player_espn_stats_fox(espn, stats, fox, SEASON, prefix, exact_tiebreak=exact_tiebreak))
    return pl.concat(frames, how="diagonal_relaxed")


def test_duplicate_names_keep_their_team_when_fox_rows_are_reversed() -> None:
    from sportsdataverse._common_crosswalk_basketball import assemble_player_espn_fox

    roster = golden("mbb_player")
    players = roster.filter(pl.col("player_name").is_duplicated())
    assert players.height == 73
    exact = players.filter(pl.col("match_method") == "exact_name")
    assert exact["player_name"].is_duplicated().any()
    espn = exact.select(*_ESPN_PLAYER)
    fox = distinct_where(exact, "fox_athlete_id", _FOX_PLAYER).reverse()
    matched = assemble_player_espn_fox(espn, fox, SEASON, exact_tiebreak=True)
    for key in ("espn_athlete_id", "fox_athlete_id"):
        assert matched[key].to_list() == exact[key].to_list()


def test_wnba_player_crosswalk_parity() -> None:
    want = golden("wnba_player")
    got = _player_espn_stats_fox(want, "wnba", exact_tiebreak=False)
    lost = same_players(got, want, ["espn_team_id", "espn_athlete_id"])
    assert lost == UNRECOVERABLE["wnba"], f"unreconstructable rejected-best rows moved: {lost}"


@pytest.mark.parametrize(
    "prefix,module,build",
    [
        ("nba", nba_crosswalk, nba_crosswalk.nba_player_crosswalk),
        ("wnba", wnba_crosswalk, wnba_crosswalk.wnba_player_crosswalk),
    ],
)
def test_pro_rosters_keep_espn_players_when_stats_does_not_match(monkeypatch, prefix, module, build) -> None:
    from sportsdataverse import _crosswalk_basketball_sources as sources

    roster = golden(f"{prefix}_player")
    teams = golden(f"{prefix}_team")
    monkeypatch.setattr(module, f"{prefix}_team_crosswalk", lambda **_: teams)

    def espn_roster(league, team_id, *args, **kwargs):
        team = roster.filter(pl.col("espn_team_id") == team_id)
        return team.select([pl.col(src).alias(dst) for src, dst in _ESPN_PLAYER.items()]).with_columns(
            pl.lit(None, dtype=pl.Utf8).alias("espn_birth_date")
        )

    def fox_roster(league, team_id, *args, **kwargs):
        team = roster.filter(pl.col("espn_team_id") == team_id)
        return distinct_where(team, "fox_athlete_id", _FOX_PLAYER)

    monkeypatch.setattr(sources, "espn_rosters", espn_roster)
    monkeypatch.setattr(sources, "stats_rosters", lambda *_args, **_kwargs: pl.DataFrame())
    monkeypatch.setattr(sources, "fox_rosters", fox_roster)
    unmatched = build(SEASON)
    assert unmatched.height == roster.height
    assert unmatched[f"{prefix}_player_id"].null_count() == roster.height
    assert (unmatched["match_method"] == "unmatched").all()
    assert unmatched["fox_athlete_id"].is_not_null().any()

    monkeypatch.setattr(sources, "espn_rosters", lambda *_args, **_kwargs: pl.DataFrame())
    empty = build(SEASON)
    assert empty.is_empty()
    assert empty.columns == unmatched.columns


def test_nba_player_crosswalk_parity() -> None:
    want = golden("nba_player")
    got = _player_espn_stats_fox(want, "nba", exact_tiebreak=True)
    lost = same_players(got, want, ["espn_team_id", "espn_athlete_id"])
    assert lost == UNRECOVERABLE["nba"], f"unreconstructable rejected-best rows moved: {lost}"


def _player_crosswalk(league: str) -> tuple[pl.DataFrame, pl.DataFrame]:
    from sportsdataverse._common_crosswalk_basketball import assemble_player_espn_fox

    want = golden(f"{league}_player")
    if league in ("wbb", "mbb"):
        got = _player_espn_fox(want, assemble_player_espn_fox, exact_tiebreak=league == "mbb")
    else:
        got = _player_espn_stats_fox(want, league, exact_tiebreak=league == "nba")
    return got, want


@pytest.mark.parametrize("league", ["wbb", "mbb", "wnba", "nba"])
def test_player_crosswalk_match_rate_floor(league: str) -> None:
    """C-L47: the player crosswalks had no match-rate floor (the NCAA-ESPN team crosswalk does).

    The oracle is the R golden's own matched share (`match_method != "unmatched"`): wbb 4,949/5,018,
    mbb 5,388/5,442, wnba 203/203, nba 395/544 (fixture README). The Python reconstruction must match
    at least that share of the same ESPN rows; a weakened matcher (a raised Jaro-Winkler floor, the
    exact-name pass skipped) drops below it while the per-row parity diff only counts moved rows.
    """
    got, want = _player_crosswalk(league)
    r_rate = float((want["match_method"] != "unmatched").mean())
    py_rate = float((got["match_method"] != "unmatched").mean())
    assert got.height == want.height, (got.height, want.height)
    assert py_rate >= r_rate, f"{league}: Python matched {py_rate:.4f} < R golden {r_rate:.4f}"
    print("PLAYER_CROSSWALK_MATCH_RATE_OK", league, round(py_rate, 4), round(r_rate, 4))


# ---------------------------------------------------------------------------
# Schedule crosswalks (complete reconstruction: both sides survive the golden)
# ---------------------------------------------------------------------------


@pytest.fixture
def wbb_schedule_inputs():
    want = golden("wbb_schedule")
    espn_games = want.filter(pl.col("espn_game_id").is_not_null()).select(
        "espn_game_id", "game_date", "home_espn_team_id", "away_espn_team_id"
    )
    bart_games = want.filter(pl.col("bart_muid").is_not_null()).select(
        pl.col("bart_muid").alias("muid"),
        pl.col("game_date"),
        pl.col("bart_team1").alias("team1"),
        pl.col("bart_team2").alias("team2"),
        pl.col("bart_winner").alias("winner"),
    )
    return want, espn_games, bart_games, golden("wbb_team")


def test_wbb_schedule_crosswalk_parity(wbb_schedule_inputs) -> None:
    want, espn_games, bart_games, teams = wbb_schedule_inputs
    got = wbb_crosswalk._assemble_schedule_crosswalk(espn_games, bart_games, teams, SEASON)
    same(got, want, ["espn_game_id", "bart_muid"])
    # A repeated batch of team records cannot multiply games or change the first match.
    repeated = wbb_crosswalk._assemble_schedule_crosswalk(espn_games, bart_games, pl.concat([teams, teams]), SEASON)
    assert_frame_equal(got, repeated)


def test_wbb_schedule_never_reuses_a_different_seasons_team_directory(wbb_schedule_inputs):
    _, espn_games, bart_games, teams = wbb_schedule_inputs
    unmatched = wbb_crosswalk._assemble_schedule_crosswalk(espn_games, bart_games, teams, SEASON - 1)
    assert unmatched.height == espn_games.height + bart_games.height
    assert set(unmatched["match_method"]) == {"espn_only", "bart_only"}


def test_wbb_schedule_rejects_a_dropped_normalized_name(monkeypatch, wbb_schedule_inputs) -> None:
    _, espn_games, bart_games, teams = wbb_schedule_inputs
    keys = wbb_crosswalk._bart_keys
    monkeypatch.setattr(wbb_crosswalk, "_bart_keys", lambda names: keys(names)[:-1])
    with pytest.raises(ValueError, match="zip"):
        wbb_crosswalk._assemble_schedule_crosswalk(espn_games, bart_games, teams, SEASON)


def test_wnba_schedule_crosswalk_parity() -> None:
    want = golden("wnba_schedule")
    espn_games = want.filter(pl.col("espn_game_id").is_not_null()).select(
        "espn_game_id", "game_date", "home_espn_team_id", "away_espn_team_id"
    )
    stats_games = want.filter(pl.col("wnba_game_id").is_not_null()).select(
        "game_date",
        "season_type",
        "wnba_game_id",
        "wnba_game_code",
        "wnba_home_team_id",
        "wnba_away_team_id",
    )
    got = wnba_crosswalk._assemble_schedule_crosswalk(espn_games, stats_games, golden("wnba_team"), SEASON)
    same(got, want, ["espn_game_id", "wnba_game_id"])


# ---------------------------------------------------------------------------
# Alias tables are transcriptions, not derivations
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("left", "right", "expected"),
    [
        # Values produced by R: stringdist::stringsim(a, b, method = "jw", p = 0.1).
        # The first four are real crosswalk pairs with an ODD transposition
        # count -- they are the only reason a `// 2` scorer bug is visible, and
        # every textbook Jaro-Winkler example has an even count.
        ("jana mbambo njoya", "jana mbombo njoya", 0.9327205882352941),
        ("nadechka keka laccen", "nadechka laccen", 0.9299999999999999),
        ("goundoba diakite bayo", "goundo diakite bayo", 0.9230576441102757),
        ("travis pourciau", "travis porciau", 0.9509523809523809),
        # Canonical stringdist examples (even transposition counts).
        ("dwayne", "duane", 0.8400000000000000),
        ("martha", "marhta", 0.9611111111111111),
        ("dixon", "dicksonx", 0.8133333333333332),
    ],
)
def test_jaro_winkler_matches_r_stringdist(left: str, right: str, expected: float) -> None:
    from sportsdataverse._common_crosswalk_basketball import jaro_winkler

    assert jaro_winkler(left, right) == pytest.approx(expected, abs=1e-15)


def test_nba_schedule_conflicts_preserve_unmatched_source_rows() -> None:
    release = FIXTURES.parent / "basketball_release_ids"
    teams = pl.read_parquet(release / "nba_team_crosswalk_2026.parquet")
    source = pl.read_parquet(release / "nba_schedule_crosswalk_2026.parquet")
    game = source.select("espn_game_id", "game_date", "home_espn_team_id", "away_espn_team_id")
    other = source.select(
        "nba_game_id", "game_date", "nba_home_team_id", "nba_away_team_id", "season_type", "nba_game_code"
    )
    assemble = nba_crosswalk._assemble_schedule_crosswalk
    match = assemble(game, other, teams, SEASON).row(0, named=True)
    assert (match["espn_game_id"], match["nba_game_id"], match["match_method"]) == ("401809234", "0022500003", "both")
    repeated = assemble(pl.concat([game, game]), other, teams, SEASON)
    assert sorted(repeated["match_method"]) == ["espn_only", "espn_only", "stats_only"]
    conflict = teams.filter(pl.col("espn_team_id") == match["home_espn_team_id"]).with_columns(
        pl.lit(match["away_espn_team_id"], dtype=teams.schema["espn_team_id"]).alias("espn_team_id")
    )
    for mapping in (pl.concat([teams, conflict]), pl.concat([conflict, teams])):
        split = assemble(game, other, mapping, SEASON)
        assert sorted(split["match_method"]) == ["espn_only", "stats_only"]


def test_alias_tables_only_merge_spellings() -> None:
    """No alias may map a name onto another alias's key (that would chain)."""
    for table in (
        wbb_crosswalk.BART_ALIAS,
        wbb_crosswalk.FOX_DISPLAY_ALIAS,
        mbb_crosswalk.BART_ALIAS,
        mbb_crosswalk.KP_ALIAS,
        mbb_crosswalk.FOX_DISPLAY_ALIAS,
    ):
        chained = {k: v for k, v in table.items() if v in table and table[v] != v}
        assert not chained, f"alias chain would change resolution order: {chained}"


def test_kp_alias_extends_bart_alias() -> None:
    """KenPom reuses every Torvik alias plus exactly four of its own."""
    extra = {k: v for k, v in mbb_crosswalk.KP_ALIAS.items() if k not in mbb_crosswalk.BART_ALIAS}
    assert extra == {
        "CSUN": "Cal State Northridge",
        "SIUE": "SIU Edwardsville",
        "Southeast Missouri": "Southeast Missouri State",
        "Texas A&M Commerce": "East Texas A&M",
    }
    shared = {k: v for k, v in mbb_crosswalk.KP_ALIAS.items() if k in mbb_crosswalk.BART_ALIAS}
    assert shared == mbb_crosswalk.BART_ALIAS


def test_mbb_schedule_requires_one_normalized_key_per_team(monkeypatch: pytest.MonkeyPatch) -> None:
    """A lost Torvik key must not shift or silently discard the matching ESPN ids."""
    teams = pl.read_parquet(FIXTURES / "mbb_team_crosswalk_assembled_2026.parquet")
    games = pl.read_parquet(FIXTURES.parent / "basketball_release_ids/mbb_schedule_crosswalk_2026.parquet")
    torvik = games.select(
        "game_date",
        muid="bart_muid",
        team1="bart_team1",
        team2="bart_team2",
        winner="bart_winner",
    )
    result = mbb_crosswalk._assemble_schedule_crosswalk(games, torvik, teams, SEASON)
    keys = ["espn_game_id", "bart_muid", "match_method"]
    assert_frame_equal(result.select(keys).sort(keys), games.select(keys).sort(keys))

    normalize = mbb_crosswalk._bart_keys
    monkeypatch.setattr(mbb_crosswalk, "_bart_keys", lambda values: normalize(values)[:-1])
    with pytest.raises(ValueError, match="zip"):
        mbb_crosswalk._assemble_schedule_crosswalk(games, torvik, teams, SEASON)


@pytest.mark.parametrize(
    ("league", "missing"),
    [("nba", "espn_team_id"), ("wnba", "espn_team_id"), ("nba", "short_name"), ("nba", "team_abbreviation")],
)
def test_pro_team_lookup_rejects_one_dropped_key(monkeypatch: pytest.MonkeyPatch, league: str, missing: str) -> None:
    """Truncating a single source column must not yield a partial team map."""
    teams = golden(league + "_team")
    espn = espn_from(teams)
    original = pl.Series.to_list

    def truncated(series: pl.Series) -> list:
        values = original(series)
        return values[:-1] if series.name == missing else values

    if missing == "espn_team_id":
        if league == "nba":
            from sportsdataverse._crosswalk_basketball_sources import stats_schedule_games

            payload = (FIXTURES.parent / "nba_stats" / "scheduleleaguev2_2025_26.json").read_text(encoding="utf8")
            stats = stats_schedule_games("nba", SEASON, transport=lambda *a: (200, payload))
            games = pl.read_parquet(FIXTURES / "espn_nba_schedule_20260302.parquet").rename(
                {"game_id": "espn_game_id", "home_id": "home_espn_team_id", "away_id": "away_espn_team_id"}
            )
            assemble = nba_crosswalk._assemble_schedule_crosswalk
        else:
            games = golden("wnba_schedule")
            stats = games.drop_nulls("wnba_game_id")
            games = games.drop_nulls("espn_game_id")
            assemble = wnba_crosswalk._assemble_schedule_crosswalk
        original_schedule = assemble(games, stats, teams, SEASON)
        duplicate = pl.concat([teams, teams.head(1)])
        assert_frame_equal(assemble(games, stats, duplicate, SEASON), original_schedule)

    monkeypatch.setattr(pl.Series, "to_list", truncated)
    with pytest.raises(ValueError, match="zip"):
        if missing == "espn_team_id":
            assemble(games, stats, teams, SEASON)
        else:

            def transport(url: str, *args: object) -> tuple[int, str]:
                filename = (
                    "leaguestandingsv3_2023_24.json"
                    if "leaguestandingsv3" in url
                    else "leaguegamelog_team_2023_24.json"
                )
                return 200, (FIXTURES.parent / "nba_stats" / filename).read_text(encoding="utf8")

            nba_crosswalk._stats_team_directory(2024, espn, transport=transport)
