"""Participant precedence on ESPN college and spring football captures.

The Dec 27, 2026 core API excerpts keep play ID, text, participant type and
athlete reference. Each game records the source URL. Names come independently
from the existing ESPN summary captures. The first Tulsa play lists the same
receiver twice. One wide participant row must still match each play.
"""

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.football.play_participants import (
    athlete_lookup_from_summary,
    coalesce_participants,
    play_participants_from_items,
)

TESTS = Path(__file__).parents[1]
CAPTURE = Path(__file__).parent / "fixtures/espn_participant_plays.json"


@pytest.mark.parametrize(
    ("game", "summary", "short", "expected"),
    [
        (
            401762505,
            "cfb/fixtures/espn_reference/summary_401762505.json.gz",
            ["B.Foley", "D.Gee Jr."],
            [("Brody Foley", "4819226"), ("Donnell Gee Jr.", "5223788")],
        ),
        (
            401517780,
            "fixtures/league_ports/xfl_summary.json",
            ["L. Akers", "B. Dillon"],
            [("Landen Akers", "4035554"), ("Brandon Dillon", "4411192")],
        ),
    ],
)
def test_receiver_precedence_and_join_order(game, summary, short, expected):
    source = next(g for g in json.loads(CAPTURE.read_bytes()) if g["game"] == game)
    items = source["items"]
    payload = (TESTS / summary).read_bytes()
    lookup = athlete_lookup_from_summary(json.loads(gzip.decompress(payload) if summary.endswith(".gz") else payload))
    parts = play_participants_from_items(items, game, athlete_lookup=lookup)
    assert parts.height == 2
    assert all(abbr in item["text"] for abbr, item in zip(short, items, strict=True))
    plays = pl.DataFrame(
        {
            "id": [item["id"] for item in items],
            "text": [item["text"] for item in items],
            "receiver_player_name": short,
        }
    )
    repeated = pl.concat([plays.tail(1), plays])
    joined = coalesce_participants(repeated, parts, prefer_ids=True)
    assert joined["id"].to_list() == repeated["id"].to_list()
    assert joined.select("receiver_player_name", "receiver_player_id").rows() == [expected[1], *expected]
    # A duplicate role on a play is valid, duplicate wide keys would multiply the plays.
    with pytest.raises(pl.exceptions.ComputeError, match="m:1"):
        coalesce_participants(plays, pl.concat([parts, parts]), prefer_ids=True)
