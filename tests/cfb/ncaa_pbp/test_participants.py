"""The NCAA adapter's ``participants=`` frame (PR E, NCAA leg), on real fixtures only.

The NCAA bundles are the committed ``final_*`` contests; ``espn_plays_{event}.json.gz`` is ESPN's
own core-v2 play list for the same two games (participant types + display names), so the tackler
agreement below is measured against what ESPN itself credits, matched play for play.
"""

from __future__ import annotations

import difflib
import gzip
import json
import re
import socket
from collections import Counter
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.ncaa_pbp.to_espn_summary import (
    _ncaa_adapter,
    _ncaa_to_espn_summary,
    _participants_frame,
)
from sportsdataverse.football.sources.dispatch import _process_game

pytestmark = pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning")

FIXTURES = Path(__file__).parent / "fixtures"
#: fixture -> (espn_event_id, season, home espn team id, away espn team id)
GAMES = {
    "final_fcs_6386315": ("401767513", 2025, "2449", "2754"),
    "final_fbs_6386337": ("401762505", 2025, "2226", "202"),
}


@pytest.fixture(autouse=True)
def _no_network(monkeypatch):
    def boom(*args, **kwargs):
        raise AssertionError("a test in this module tried to open a socket")

    monkeypatch.setattr(socket, "socket", boom)
    monkeypatch.setattr(socket, "create_connection", boom)


def _gz(name: str) -> dict:
    with gzip.open(FIXTURES / f"{name}.json.gz", "rt", encoding="utf-8") as fh:
        return json.load(fh)


def _row(name: str) -> dict:
    espn_id, season, home, away = GAMES[name]
    return {
        "espn_event_id": espn_id,
        "season": season,
        "home_espn_team_id": home,
        "away_espn_team_id": away,
        "ncaa_game_id": name.rsplit("_", 1)[-1],
    }


def _project(name: str) -> tuple[list[dict], list[dict]]:
    rows: list[dict] = []
    summary, _ = _ncaa_to_espn_summary(_gz(name), _row(name), participants=rows)
    plays = [p for d in summary["drives"]["previous"] for p in d["plays"]]
    return plays, rows


# --- the frame ----------------------------------------------------------------------------------


@pytest.mark.parametrize("name", list(GAMES))
def test_the_frame_is_keyed_by_the_play_ids_the_summary_carries(name):
    plays, rows = _project(name)
    frame = _participants_frame(rows)
    assert frame is not None
    assert frame.schema["play_id"] == pl.Int64
    assert frame.schema["game_id"] == pl.Int64
    assert set(frame["play_id"].to_list()) <= {int(p["id"]) for p in plays}
    assert frame["game_id"].unique().to_list() == [int(GAMES[name][0])]


@pytest.mark.parametrize("name", list(GAMES))
def test_every_athlete_id_is_null_and_names_are_first_last(name):
    """NCAA states no ESPN id, so none is invented; names are cfbfastR's "First Last"."""
    _, rows = _project(name)
    frame = _participants_frame(rows)
    id_cols = [c for c in frame.columns if c.endswith(("_player_id", "_position_id"))]
    assert id_cols
    assert all(frame[c].null_count() == frame.height for c in id_cols)
    names = [r["player_name"] for r in rows]
    assert names and not [n for n in names if "," in n or n.startswith("#")]


def test_tackles_follow_espns_cfb_encoding():
    """One bracketed tackler is a ``tackler``; two are two ``assisted_by`` and no ``tackler``."""
    plays, rows = _project("final_fbs_6386337")
    by_play: dict[str, list[str]] = {}
    for r in rows:
        by_play.setdefault(r["play_id"], []).append(r["participant_type"])
    text = {p["id"]: p["text"] for p in plays}
    two = [pid for pid, t in by_play.items() if t.count("assisted_by") == 2]
    one = [pid for pid, t in by_play.items() if "tackler" in t]
    assert len(two) >= 20 and len(one) >= 60
    assert not [pid for pid in two if "tackler" in by_play[pid]]
    assert all(re.search(r"\([^()]+;[^()]+\)", text[pid]) for pid in two)
    assert not [pid for pid, t in by_play.items() if t.count("assisted_by") == 1]


def test_a_sacks_bracketed_names_are_sackers_not_tacklers():
    plays, rows = _project("final_fbs_6386337")
    sacks = {p["id"] for p in plays if "sacked" in p["text"]}
    roles = {(r["play_id"], r["participant_type"]) for r in rows if r["play_id"] in sacks}
    assert {t for _, t in roles} >= {"passer", "sacked_by"}
    assert not {t for _, t in roles} & {"tackler", "assisted_by"}
    assert len({pid for pid, t in roles if t == "sacked_by"}) == len(sacks) == 5


def test_hurrier_pass_defender_forcer_and_penalized_are_participants():
    _, rows = _project("final_fbs_6386337")
    counts = Counter(r["participant_type"] for r in rows)
    assert counts["hurrier"] == 8  # 7 plays, one names two hurriers
    assert counts["forced_by"] == 1
    assert counts["penalized"] >= 4
    assert counts["pass_defender"] >= 10  # 10 breakups, plus the interceptors


# --- agreement with ESPN's own participants --------------------------------------------------------

_KINDS = (
    ("kickoff", r"kickoff"),
    ("punt", r"\bpunt"),
    ("fg", r"field goal"),
    ("try", r"kick attempt|extra point|two-point|conversion"),
    ("sack", r"sacked"),
    ("int", r"intercept"),
    ("comp", r"pass complete"),
    ("inc", r"pass incomplete"),
    ("timeout", r"timeout"),
    ("rush", r"\brush\b|\brun\b|scramble|kneel"),
    ("pen", r"penalty"),
)
_YARDS = re.compile(r"(?:for|of|punt|kickoff) (\d+) (?:yards?|yds?)")


def _signature(period: int, text: str) -> tuple:
    """(period, kind, first yardage): what an NCAA and an ESPN text of one play share."""
    t = re.sub(r"^\(\d{1,2}:\d{2}\)\s*", "", text.lower())
    y = _YARDS.search(t)
    return period, next((k for k, p in _KINDS if re.search(p, t)), "other"), int(y.group(1)) if y else None


def _norm(name: str | None) -> str:
    toks = re.sub(r"[^a-z ]", "", re.sub(r"[.\-']", "", (name or "").lower())).split()
    return " ".join(t for t in toks if t not in {"jr", "sr", "ii", "iii", "iv", "v"})


@pytest.mark.parametrize(
    ("name", "set_floor", "name_floor"),
    # measured: FCS 84/87 sets equal, 107/109 names; FBS 77/97 sets, 102/122 names (the FBS crew
    # credits a second tackler ESPN does not on ~1 play in 6 -- a scorer difference, not a parse one)
    [("final_fcs_6386315", 0.95, 0.97), ("final_fbs_6386337", 0.78, 0.82)],
)
def test_tacklers_agree_with_espns_participants_on_the_same_game(name, set_floor, name_floor):
    plays, rows = _project(name)
    espn = _gz(f"espn_plays_{GAMES[name][0]}")["plays"]
    ours: dict[str, set[str]] = {}
    for r in rows:
        if r["participant_type"] in ("tackler", "assisted_by"):
            ours.setdefault(r["play_id"], set()).add(_norm(r["player_name"]))
    a = [_signature(p["period"]["number"], p["text"]) for p in plays]
    b = [_signature(e["period"], e["text"]) for e in espn]
    blocks = difflib.SequenceMatcher(None, a, b, autojunk=False).get_matching_blocks()
    pairs = [(plays[i + k], espn[j + k]) for i, j, size in blocks for k in range(size)]
    assert len(pairs) >= 0.8 * len(plays)
    both = equal = n_ours = shared = 0
    for n, e in pairs:
        theirs = {_norm(x["name"]) for x in e["participants"] if x["type"] in ("tackler", "assistedBy")}
        mine = ours.get(n["id"], set())
        if mine and theirs:
            both += 1
            equal += mine == theirs
            n_ours += len(mine)
            shared += len(mine & theirs)
    assert both >= 80
    assert equal / both >= set_floor
    assert shared / n_ours >= name_floor


# --- through the adapter and the processor ----------------------------------------------------------


def test_the_adapter_hands_its_own_frame_unless_the_caller_passed_one():
    from types import SimpleNamespace

    name = "final_fbs_6386337"
    ctx = SimpleNamespace(payload=_gz(name), idmap_row=_row(name), participants=None, odds_override=None)
    adapted = _ncaa_adapter("cfb", int(GAMES[name][0]), ctx)
    assert adapted.participants is not None
    assert "tackler_player_name" in adapted.participants.columns
    assert "assisted_by_player_names" in adapted.participants.columns
    passed = pl.DataFrame({"game_id": [1], "play_id": [1]})
    ctx.participants = passed
    assert _ncaa_adapter("cfb", int(GAMES[name][0]), ctx).participants is passed


def test_the_processed_names_are_first_last_and_the_sacker_and_fg_kicker_fill():
    """The processor used to keep NCAA's "Last,First" (0% equal to ESPN's names on 6 sample
    games); with the frame it reads "First Last", and the sacker / FG kicker are filled."""
    name = "final_fbs_6386337"
    frame = _process_game(
        "cfb",
        int(GAMES[name][0]),
        source="ncaa",
        fallthrough=False,
        payloads={"ncaa": _gz(name)},
        idmap_row=_row(name),
    ).plays_frame
    for col in ("passer_player_name", "rusher_player_name", "receiver_player_name"):
        names = frame[col].drop_nulls()
        assert names.len() > 20, col
        assert not names.str.contains(",").any(), col
    sacks = frame.filter(pl.col("text").str.contains("sacked"))
    assert sacks.height == 5
    assert sacks["sack_player_name"].null_count() == 0
    fg = frame.filter(pl.col("fg_attempt") == True)  # noqa: E712
    assert fg.height and fg["fg_kicker_player_name"].null_count() == 0
    assert not fg["fg_kicker_player_name"].str.contains(",").any()
