"""Yahoo participants frame: roles read off the placeholders, checked against ESPN on the same plays.

Four real games, both feeds, committed under ``tests/cfb/fixtures/yahoo_cfb/participants/``:
the trimmed Yahoo shangrila game object and ESPN's own participants for the same event (provenance
and trim in that directory's README). **No test here reaches the network.**

Plays are paired on a game-state key that occurs once per game on both feeds (period, down,
distance, yards to the end zone, possession), as the summary parity gate pairs them; the names
each feed gives a role on a paired play are then compared. The pinned floors are the observed
rates, never lowered.
"""

from __future__ import annotations

import gzip
import json
import re
import unicodedata
from collections import Counter
from pathlib import Path
from typing import Any, Dict, List, Tuple

import polars as pl
import pytest

from sportsdataverse.cfb.yahoo_pbp import participants as yp
from sportsdataverse.cfb.yahoo_pbp.to_espn_summary import _yahoo_adapter, _yahoo_to_espn_summary
from sportsdataverse.football.positions import POSITIONS
from sportsdataverse.football.sources.contract import KNOWN_LOSSY
from sportsdataverse.football.sources.dispatch import SourceContext, _process_game

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "yahoo_cfb" / "participants"
#: ESPN event id -> Yahoo game id, the four sample games of the actor-field-gap note.
GAMES = {
    401752764: "ncaaf.g.202511080072",  # 2025, Auburn @ Vanderbilt
    401752706: "ncaaf.g.202509130083",  # 2025, UTEP @ Texas
    401856685: "ncaaf.g.202609190073",  # 2026, Alabama @ Florida St.
    401856674: "ncaaf.g.202609120069",  # 2026, Kentucky @ Alabama
}
_ADMIN = {"Timeout", "End Period", "End of Half", "End of Game", "Coin Toss", "Official Timeout"}
_SUFFIX = re.compile(r"\b(jr|sr|ii|iii|iv|v)\b")

#: Observed on the four games (2026-11-30); floors, never re-pinned down. ``n`` is the paired plays
#: where both feeds name the role (a smaller n is a coverage regression even at the same rate).
#: Every miss below 1.0 was read by hand and is the two feeds disagreeing, not a misread clause:
#: tackle 257/260 (Yahoo names another player), sacked_by 14/15, and the fumble roles, where ESPN
#: files the fumbling ball carrier as the recoverer of his own fumble and Yahoo names the player
#: who fell on it (fumbler 4/7, recoverer 2/6).
PINNED: Dict[str, Tuple[float, int]] = {
    "passer": (1.0, 239),
    "receiver": (1.0, 214),
    "rusher": (1.0, 233),
    "tackle": (0.988, 260),
    "sacked_by": (0.933, 15),
    "pass_defender": (1.0, 5),
    "returner": (1.0, 19),
    "punter": (1.0, 23),
    "kicker": (1.0, 2),
    "scorer": (1.0, 32),
    "pat_scorer": (1.0, 29),
    "pat_passer": (1.0, 2),
    "fumbler": (0.571, 7),
    "recoverer": (0.333, 6),
}


def _load(name: str) -> Any:
    with gzip.open(FIX / name, "rt", encoding="utf-8") as fh:
        return json.load(fh)


def _norm(name: str) -> str:
    folded = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode().lower()
    folded = _SUFFIX.sub("", re.sub(r"[^a-z ]", " ", folded))
    return " ".join(folded.split())


def _row(espn: Dict[str, Any]) -> Dict[str, str]:
    return {k: espn[k] for k in ("espn_event_id", "home_espn_team_id", "away_espn_team_id")}


@pytest.fixture(scope="module")
def games() -> Dict[int, Tuple[dict, dict]]:
    return {eid: (_load(f"{yid}.json.gz"), _load(f"espn_{eid}.json.gz")) for eid, yid in GAMES.items()}


def _yahoo_frame(game: dict, espn: dict) -> Tuple[dict, pl.DataFrame]:
    play_ids: Dict[str, str] = {}
    summary, _notes = _yahoo_to_espn_summary(game, _row(espn), play_ids=play_ids)
    return summary, yp._yahoo_participants(game, play_ids, int(espn["espn_event_id"]))


def _unique(rows: List[Tuple[tuple, Any]]) -> Dict[tuple, Any]:
    counts = Counter(k for k, _ in rows)
    return {k: v for k, v in rows if counts[k] == 1}


def _pairs(summary: dict, espn: dict) -> List[Tuple[str, dict]]:
    """``(yahoo play id, ESPN play)`` for every snap whose state key is unique on both feeds."""
    yahoo_rows = [
        (
            (
                p["period"]["number"],
                p["start"]["down"],
                p["start"]["distance"],
                p["start"]["yardsToEndzone"],
                str(p["start"]["team"]["id"]),
            ),
            p["id"],
        )
        for d in summary["drives"]["previous"]
        for p in d["plays"]
        if p["type"]["text"] not in _ADMIN
    ]
    espn_rows = [
        ((p["period"], p["down"], p["distance"], p["yardsToEndzone"], p["team"]), p)
        for p in espn["plays"]
        if p["type"] not in _ADMIN
    ]
    left, right = _unique(yahoo_rows), _unique(espn_rows)
    return [(left[k], right[k]) for k in left.keys() & right.keys()]


def _names_by_role(parts: pl.DataFrame) -> Dict[str, Dict[str, List[str]]]:
    out: Dict[str, Dict[str, List[str]]] = {}
    roles = [c[: -len("_player_names")] for c in parts.columns if c.endswith("_player_names")]
    for row in parts.select("play_id", *[f"{r}_player_names" for r in roles]).to_dicts():
        out[str(row["play_id"])] = {r: [n for n in row[f"{r}_player_names"] if n] for r in roles}
    return out


def _agreement(games: Dict[int, Tuple[dict, dict]]) -> Dict[str, Tuple[float, int]]:
    """Per role: share of paired plays naming the role on both feeds whose names agree, and that count.

    ``tackle`` pools ``tackler`` + ``assisted_by`` on each side (Yahoo names one tackler where ESPN
    may split the tackle in two), and agrees when every Yahoo tackler is one of ESPN's.
    """
    hits: Counter = Counter()
    both: Counter = Counter()
    for game, espn in games.values():
        summary, parts = _yahoo_frame(game, espn)
        yahoo = _names_by_role(parts)
        for yahoo_id, espn_play in _pairs(summary, espn):
            mine, theirs = yahoo.get(yahoo_id, {}), espn_play["participants"]
            for role in set(mine) | set(theirs):
                if role in ("tackler", "assisted_by"):
                    continue
                a, b = {_norm(n) for n in mine.get(role, [])}, {_norm(n) for n in theirs.get(role, [])}
                if a and b:
                    both[role] += 1
                    hits[role] += a == b
            a = {_norm(n) for r in ("tackler", "assisted_by") for n in mine.get(r, [])}
            b = {_norm(n) for r in ("tackler", "assisted_by") for n in theirs.get(r, [])}
            if a and b:
                both["tackle"] += 1
                hits["tackle"] += a <= b
    return {role: (hits[role] / both[role], both[role]) for role in both}


def test_role_names_agree_with_espn(games):
    rates = _agreement(games)
    low = {
        role: (rates.get(role), floor)
        for role, floor in PINNED.items()
        if rates.get(role, (0.0, 0))[0] < floor[0] or rates.get(role, (0.0, 0))[1] < floor[1]
    }
    assert low == {}


def test_yahoo_ids_never_reach_an_espn_id_column(games):
    for game, espn in games.values():
        _summary, parts = _yahoo_frame(game, espn)
        ids = [c for c in parts.columns if c.endswith("_player_id")]
        assert ids, "no id column: the frame shape changed"
        assert all(parts[c].null_count() == parts.height for c in ids), "an ESPN-id column holds a value"
        for c in (c for c in parts.columns if c.endswith("_player_ids")):
            assert parts[c].list.drop_nulls().list.len().sum() == 0, c
        yahoo = [c for c in parts.columns if c.endswith("_yahoo_id")]
        assert yahoo and parts.select(pl.concat_list(yahoo).list.drop_nulls().list.len().sum()).item() > 0


def test_tackle_clauses_follow_espns_cfb_encoding(games):
    """One tackler is a ``tackler``; two are two ``assisted_by`` and no tackler (ESPN's CFB shared tackle)."""
    one = yp._play_roles("[ncaaf.p.1] rushed for 4 yard gain, tackled by [ncaaf.p.2]", "RUSH")
    two = yp._play_roles("[ncaaf.p.1] rushed for 4 yard gain, tackled by [ncaaf.p.2] and [ncaaf.p.3]", "RUSH")
    assert one == [("rusher", "ncaaf.p.1"), ("tackler", "ncaaf.p.2")]
    assert two == [("rusher", "ncaaf.p.1"), ("assistedBy", "ncaaf.p.2"), ("assistedBy", "ncaaf.p.3")]
    # and the real payloads carry the measured tackle-clause coverage: 2025 states far more than 2026
    clauses = {
        eid: sum("tackled by" in (p.get("text") or "") for p in g["playByPlay"]) for eid, (g, _) in games.items()
    }
    assert clauses[401752706] > 90 and clauses[401856674] < 15


def test_every_placeholder_gets_a_role(games):
    for game, espn in games.values():
        play_ids: Dict[str, str] = {}
        _yahoo_to_espn_summary(game, _row(espn), play_ids=play_ids)
        assert yp._unassigned_placeholders(game, play_ids) == 0


def test_jersey_and_position_come_from_the_lineups(games):
    game, espn = games[401856685]
    _summary, parts = _yahoo_frame(game, espn)
    lineup = yp._lineup_details(game)
    espn_abbrs = {abbr for abbr, _group in POSITIONS.values()}
    checked = 0
    for row in (
        parts.select("passer_yahoo_id", "passer_player_jersey", "passer_player_position")
        .drop_nulls("passer_yahoo_id")
        .iter_rows()
    ):
        pid, jersey, position = row
        assert jersey == lineup[pid]["jersey"]
        assert position is None or position in espn_abbrs
        checked += 1
    assert checked > 50
    assert set(yp._YAHOO_POSITION_TO_ESPN.values()) <= set(POSITIONS)


def test_try_actors_land_on_the_touchdown(games):
    game, espn = games[401752764]
    _summary, parts = _yahoo_frame(game, espn)
    tds = parts.filter(pl.col("scorer_player_name").is_not_null() & pl.col("pat_scorer_player_name").is_not_null())
    assert tds.height >= 8
    two_point = parts.filter(pl.col("pat_passer_player_name").is_not_null())
    assert two_point.height == 1 and two_point["pat_passer_player_name"].item()


def test_adapter_hands_the_frame_to_the_processor_offline(games, monkeypatch):
    game, espn = games[401752706]
    import sportsdataverse.cfb.cfb_game_rosters as rosters

    def _no_network(*_a, **_k):
        raise AssertionError("the summary= run fetched a roster")

    monkeypatch.setattr(rosters, "_game_roster_entries", _no_network)
    adapted = _yahoo_adapter("cfb", 401752706, SourceContext(idmap_row=_row(espn), payload=game))
    assert adapted.participants is not None and adapted.participants.height > 100
    processed = _process_game(
        "cfb", 401752706, source="yahoo", fallthrough=False, payloads={"yahoo": game}, idmap_row=_row(espn)
    )
    frame = processed.plays_frame
    assert processed.processor.join_participants is False
    assert processed.processor.participants is not None
    ints = frame.filter(pl.col("int") == True)  # noqa: E712
    assert ints.height and ints["interception_player_name"].null_count() == 0
    # the three names KNOWN_LOSSY no longer lists for Yahoo, and the passer the text path read as "TEAM"
    fgs = frame.filter(pl.col("fg_attempt") == True)  # noqa: E712
    assert fgs.height and fgs["fg_kicker_player_name"].null_count() == 0
    fumbles = frame.filter(pl.col("fumble_vec") == True)  # noqa: E712
    assert fumbles.height and fumbles["fumble_recovered_player_name"].null_count() == 0
    passes = frame.filter(pl.col("pass") == True)  # noqa: E712
    assert passes.height > 50 and (passes["passer_player_name"] == "TEAM").sum() == 0
    lossy = KNOWN_LOSSY[("cfb", "yahoo")]
    assert not {"fg_kicker_player_name", "fumble_recovered_player_name", "interception_player_name"} & set(lossy)
    ids = [c for c in frame.columns if c.endswith("_player_id")]
    assert not any(frame[c].cast(pl.Utf8).str.starts_with("ncaaf.").any() for c in ids)
