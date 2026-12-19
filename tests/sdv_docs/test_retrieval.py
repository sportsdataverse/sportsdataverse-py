"""Retrieval set: real questions against a full (online) index build.

Runs only when SDV_DOCS_RETRIEVAL_DB is set (unset = skip; set but empty or pointing
at a missing file = FAIL, so a misconfigured CI step cannot pass silently). The docs-index workflow sets it,
and a failure there blocks publishing. Never lower an expectation to make it pass:
fix the builder or the ranking.
"""

import os
from pathlib import Path

import pytest
import yaml

from sdv_docs import server
from sdv_docs.index import Index

DB = os.environ.get("SDV_DOCS_RETRIEVAL_DB")
CASES = yaml.safe_load((Path(__file__).parent / "retrieval.yaml").read_text(encoding="utf-8"))

pytestmark = pytest.mark.skipif(DB is None, reason="set SDV_DOCS_RETRIEVAL_DB to a full sdv-docs index build")


def test_retrieval_db_exists():
    assert DB and Path(DB).is_file(), f"retrieval DB missing: {DB!r}"


@pytest.mark.parametrize("query", ["WNBA: shot chart", "WNBA_ shot chart", "__WNBA__ shot chart"])
def test_league_in_query_prioritizes_exact_matches_without_filtering_other_leagues(query: str):
    # The NBA scoring helper mentions WNBA in its parameters. It should still be
    # discoverable, after the shot chart wrappers that belong to the WNBA.
    with Index(Path(DB)) as ix:
        hits = ix.search(query, kind="function", lang="python")
    names = [hit["name"] for hit in hits]
    assert names.index("wnba_stats_shotchartdetail") < names.index("score_shot_xpoints")


@pytest.mark.parametrize("league", ["fiba_hub", "nbl_au"])
def test_compound_league_finds_functions_with_shorter_prefixes(league: str):
    with Index(Path(DB)) as ix:
        expected = {
            row["name"]
            for row in ix.con.execute("SELECT name FROM functions WHERE lang = 'python' AND league = ?", (league,))
        }
        assert expected
        for query in (league.upper(), league.replace("_", " ")):
            hits = ix.search(query, kind="function", lang="python", limit=len(expected))
            assert hits.op == "AND"
            assert {row["name"] for row in hits} == expected


def test_every_lookup_has_at_least_six_cases():
    groups = [c["id"].split("-")[0] for c in CASES]
    for g in ("col", "fn", "ep", "ds"):
        assert groups.count(g) >= 6, g


@pytest.mark.parametrize("case", CASES, ids=[c["id"] for c in CASES])
def test_retrieval(case, monkeypatch):
    monkeypatch.setenv("SDV_DOCS_DB", DB)
    out = getattr(server, case["tool"])(**case["args"])
    top = (
        "\n".join([line for line in out.splitlines() if line.startswith("- ")][: case["top"]]) if "top" in case else out
    )
    for s in case["expect"]:
        where = f"the first {case['top']} results" if "top" in case else "the output"
        assert s in top, f"{case['id']}: {s!r} not in {where}:\n{out[:2000]}"
    for s in case.get("reject", []):
        assert s not in out, f"{case['id']}: {s!r} unexpectedly in output"
