"""``espn_num``: ESPN's box display values to numbers, with the "no value" placeholders as null."""

from __future__ import annotations

import pytest

from sportsdataverse.football.espn_box import espn_num, parse_espn_player_box


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("12", 12),
        ("-3", -3),
        ("0.5", 0.5),
        ("--", None),
        ("-", None),
        ("", None),
        (" -- ", None),
        ("8-37", "8-37"),
        ("16/32", "16/32"),
        ("31:24", "31:24"),
        (7, 7),
        (None, None),
    ],
)
def test_espn_num(raw, expected):
    assert espn_num(raw) == expected


def test_a_quarterback_without_a_qbr_is_null_not_text():
    # ESPN's CFB passing box (401761593): one QB rated, one reading "--"
    box = {
        "players": [
            {
                "team": {"id": "1", "abbreviation": "A"},
                "statistics": [
                    {
                        "name": "passing",
                        "keys": ["adjQBR"],
                        "athletes": [
                            {"athlete": {"id": "9", "displayName": "X Y"}, "stats": ["97.7"]},
                            {"athlete": {"id": "8", "displayName": "Z W"}, "stats": ["--"]},
                        ],
                    }
                ],
            }
        ]
    }
    assert [r["adjQBR"] for r in parse_espn_player_box(box)] == [97.7, None]
