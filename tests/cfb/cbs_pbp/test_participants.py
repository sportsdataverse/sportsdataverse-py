"""CBS subplays + text -> the ``participants=`` frame, checked against ESPN's own participants.

Real payloads only, and no test reaches the network. Each ``cbs_cfb_{event}_participants`` fixture
carries one game's trimmed CBS NAPI bundle beside the same game's ESPN play states and ESPN
participant names (``espn_play_participants``), both captured 2026-11-30 for the actor-field-gap
study. OSU @ TEX reuses the bundle and ESPN participants already committed for the finals gate.

CBS's play ids are not ESPN's, so a CBS row is paired with the ESPN play holding the same unique
state (:data:`KEY`). A role is **agreed** when ESPN lists the same player (first initial and
surname) for that type on the paired play; the floors are what these games observed and are
never lowered.
"""

from __future__ import annotations

import collections
import gzip
import json
import re
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cbs_pbp.participants import (
    ATHLETE_MAP_KEY,
    _cbs_participants,
    _display,
    _penalized,
    _text_actors,
)
from sportsdataverse.cfb.cbs_pbp.to_espn_summary import _cbs_adapter
from sportsdataverse.football.sources.dispatch import SourceContext, _process_game

FIX = Path(__file__).resolve().parents[1] / "fixtures"
GAMES = ("401752764", "401856674")
OSU_TEX = 401856682
OSU_TEX_ROW = {
    "league": "cfb",
    "season": 2026,
    "season_type": 2,
    "week": 3,
    "espn_event_id": str(OSU_TEX),
    "home_espn_team_id": "251",
    "away_espn_team_id": "194",
}
KEY = ("period", "down", "distance", "yardsToEndzone", "team_id")
ADMIN = {"Timeout", "End Period", "End of Half", "End of Game", "End of Regulation", "Two-minute warning"}
SUFFIX = {"jr", "sr", "ii", "iii", "iv"}
#: Observed per-role agreement on the two fixture games (287 paired plays, where ESPN lists the
#: type): passer 129/129, receiver 122/122, rusher 111/114 (CBS names K.Riley on three R.Morgan
#: carries), tackler 68/68, assisted_by 57/58, penalized 19/19, pat_scorer / scorer 14/14,
#: kicker / punter 11/11, sacked_by 6/7, returner 3/3. Fumble roles are not pinned: on these plays
#: ESPN's own ``fumbler`` / ``recoverer`` participants contradict ESPN's own text (CBS matches the
#: text), and the two charting vendors name different forcers. OSU @ TEX's committed ESPN frame
#: is scalar (first participant only), so it cannot judge a second assistant and is left out.
FLOORS = {
    "assisted_by": 0.98,
    "passer": 1.0,
    "receiver": 1.0,
    "rusher": 0.97,
    "tackler": 1.0,
    "penalized": 1.0,
    "kicker": 1.0,
    "punter": 1.0,
    "returner": 1.0,
    "scorer": 1.0,
    "pat_scorer": 1.0,
    "sacked_by": 0.85,
}


def _fixture(eid: str) -> dict:
    with gzip.open(FIX / "cbs_cfb" / f"cbs_cfb_{eid}_participants.json.gz", "rt", encoding="utf-8") as fh:
        return json.load(fh)


def _osu_tex() -> dict:
    with gzip.open(FIX / "cbs_cfb" / "cbs_cfb_401856682.json.gz", "rt", encoding="utf-8") as fh:
        bundle = json.load(fh)
    summary = json.loads((FIX / f"summary_{OSU_TEX}.json").read_text(encoding="utf-8"))
    plays = [p for d in summary["drives"]["previous"] for p in d["plays"]]
    espn_plays = [
        {
            "id": p["id"],
            "period": p["period"]["number"],
            "type": p["type"].get("text"),
            "start": {**{k: p["start"].get(k) for k in KEY[1:4]}, "team_id": str(p["start"]["team"]["id"])},
        }
        for p in plays
    ]
    wide = json.loads((FIX / "participants_401856682.json").read_text(encoding="utf-8"))
    parts = [
        {
            "play_id": str(r["play_id"]),
            **{
                f"{k[: -len('_player_name')]}_player_names": [v]
                for k, v in r.items()
                if k.endswith("_player_name") and v
            },
        }
        for r in wide
    ]
    return {
        "espn_event_id": str(OSU_TEX),
        "idmap_row": OSU_TEX_ROW,
        "cbs": bundle,
        "espn_plays": espn_plays,
        "espn_participants": parts,
    }


@pytest.fixture(scope="module")
def games() -> list[tuple[dict, object]]:
    out = []
    for doc in [*(_fixture(e) for e in GAMES), _osu_tex()]:
        adapted = _cbs_adapter(
            "cfb", int(doc["espn_event_id"]), SourceContext(idmap_row=doc["idmap_row"], payload=doc["cbs"])
        )
        out.append((doc, adapted))
    return out


def _key_name(name: str) -> tuple[str, str] | None:
    toks = [t for t in re.split(r"[\s.]+", str(name or "").lower()) if t and t not in SUFFIX]
    return (toks[0][0], re.sub(r"[^a-z]", "", toks[-1])) if len(toks) >= 2 else None


def _same(cbs: str, espn: str) -> bool:
    """Same player: first initial and surname (CBS cuts a hyphenated surname: "S.Smith" = Smith-Reed)."""
    a, b = _key_name(cbs), _key_name(espn)
    return bool(a and b and a[0] == b[0] and (a[1] == b[1] or ("-" in espn and b[1].startswith(a[1]))))


def _pairs(doc: dict, adapted) -> dict[int, str]:
    """CBS row id -> ESPN play id, on a state held by exactly one snap on each side."""
    cbs = [p for d in adapted.summary["drives"]["previous"] for p in d["plays"] if p["type"]["text"] not in ADMIN]
    espn = [p for p in doc["espn_plays"] if p["type"] not in ADMIN]

    def k_cbs(p):
        s = p["start"]
        return (p["period"]["number"], s["down"], s["distance"], s["yardsToEndzone"], str(s["team"]["id"]))

    def k_espn(p):
        return (p["period"], *(p["start"][k] for k in KEY[1:]))

    ck, ek = collections.Counter(map(k_cbs, cbs)), collections.Counter(map(k_espn, espn))
    by_state = {k_espn(p): p["id"] for p in espn if ek[k_espn(p)] == 1}
    return {int(p["id"]): str(by_state[k_cbs(p)]) for p in cbs if ck[k_cbs(p)] == 1 and k_cbs(p) in by_state}


def _agreement(games) -> dict[str, collections.Counter]:
    tally: dict[str, collections.Counter] = collections.defaultdict(collections.Counter)
    for doc, adapted in games:
        pairs = _pairs(doc, adapted)
        espn = {r["play_id"]: r for r in doc["espn_participants"]}
        for row in adapted.participants.to_dicts():
            ref = espn.get(pairs.get(row["play_id"], ""), {})
            for col, names in row.items():
                if not col.endswith("_player_names") or not names or row["play_id"] not in pairs:
                    continue
                role, espn_names = col[: -len("_player_names")], ref.get(col) or []
                for name in names:
                    verdict = (
                        "none"
                        if not espn_names
                        else ("agree" if any(_same(name, e) for e in espn_names) else "disagree")
                    )
                    tally[role][verdict] += 1
    return tally


def test_most_cbs_snaps_pair_to_an_espn_play(games):
    for doc, adapted in games:
        snaps = [p for d in adapted.summary["drives"]["previous"] for p in d["plays"] if p["type"]["text"] not in ADMIN]
        assert len(_pairs(doc, adapted)) / len(snaps) >= 0.75, doc["espn_event_id"]


def test_every_role_cbs_carries_agrees_with_espn_participants(games):
    tally = _agreement(games[: len(GAMES)])
    rates = {r: c["agree"] / (c["agree"] + c["disagree"]) for r, c in tally.items() if c["agree"] + c["disagree"]}
    below = {r: round(rates.get(r, 0.0), 4) for r, floor in FLOORS.items() if rates.get(r, 0.0) < floor}
    assert below == {}, (below, {r: dict(c) for r, c in tally.items()})
    # the roles CBS states only in its text are there, not just the typed ones
    assert {"tackler", "assisted_by", "penalized", "forced_by", "recoverer", "fumbler"} <= set(tally)


def test_no_cbs_id_ever_reaches_an_espn_id_column(games):
    for doc, adapted in games:
        cbs_ids = {
            str(v)
            for p in doc["cbs"]["plays"]["plays"]
            for s in (p.get("subplays") or {}).get("subplay") or []
            for body in s.values()
            if isinstance(body, dict)
            for k, v in body.items()
            if f"{k}_name" in body
        }
        frame = adapted.participants
        ids = [c for c in frame.columns if c.endswith("_player_id")]
        assert ids and all(frame[c].null_count() == frame.height for c in ids)
        lists = [c for c in frame.columns if c.endswith("_player_ids")]
        assert not {v for c in lists for vs in frame[c].to_list() for v in vs if v is not None} & cbs_ids


def test_an_id_map_resolves_only_the_ids_it_names(games):
    doc, _ = games[0]
    passer = next(
        s["complete_pass"]
        for p in doc["cbs"]["plays"]["plays"]
        for s in (p.get("subplays") or {}).get("subplay") or []
        if "complete_pass" in s
    )
    row = {**doc["idmap_row"], ATHLETE_MAP_KEY: {passer["passer"]: "4433970"}}
    frame = _cbs_adapter(
        "cfb", int(doc["espn_event_id"]), SourceContext(idmap_row=row, payload=doc["cbs"])
    ).participants
    assert set(frame["passer_player_id"].drop_nulls().to_list()) == {"4433970"}
    named = frame.filter(pl.col("passer_player_name") == _display(passer["passer_name"]))
    assert named.height and named["passer_player_id"].null_count() == 0
    # the mapped player resolves in every role he holds (a QB's carries too); nobody else does
    ids = [c for c in frame.columns if c.endswith("_player_id")]
    assert {v for c in ids for v in frame[c].drop_nulls().to_list()} == {"4433970"}
    text_only = [f"{r}_player_id" for r in ("tackler", "assisted_by", "penalized") if f"{r}_player_id" in frame.columns]
    assert text_only and all(frame[c].null_count() == frame.height for c in text_only)


def test_a_folded_try_credits_its_kicker_on_the_touchdown_row(games):
    for _, adapted in games:
        plays = {int(p["id"]): p for d in adapted.summary["drives"]["previous"] for p in d["plays"]}
        frame = adapted.participants.filter(pl.col("pat_scorer_player_name").is_not_null())
        assert frame.height
        assert all(plays[pid]["scoringPlay"] for pid in frame["play_id"].to_list())


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        # one name is a solo tackle; two, with or without the ";", are ESPN's two assistedBy
        ("S.Alexander rushed for 3 yards. Tackled by R.Woodyard at VAN 28.", [("tackler", "R. Woodyard")]),
        (
            "S.Alexander rushed for 1 yards. Tackled by R.Woodyard J.Hardy at AUB 47.",
            [("assistedBy", "R. Woodyard"), ("assistedBy", "J. Hardy")],
        ),
        (
            "O.Kromah rushed for -2 yards. Tackled by D.Umeozulu; C.McDonald at ALA 12.",
            [("assistedBy", "D. Umeozulu"), ("assistedBy", "C. McDonald")],
        ),
        # a team credits no player
        ("K.Riley rushed for 2 yards. Tackled by UK at UK 30.", []),
        # a team-only foul names no player; a player's foul does
        ("PENALTY on VAN-VAN Delay of Game 5 yards accepted.", []),
        ("PENALTY on AUB-X.Chaplin False Start 5 yards accepted.", [("penalized", "X. Chaplin")]),
        (
            "M.Young rushed for 3 yards. M.Young FUMBLES forced by E.Winters. Fumble RECOVERED by AUB-K.Faulk at "
            "AUB 35. Tackled by VAN at AUB 35.",
            [("fumbler", "M. Young"), ("forcedBy", "E. Winters"), ("recoverer", "K. Faulk")],
        ),
        ("A.Manning steps back to pass. Pass incomplete intended for R.Wingo.", [("receiver", "R. Wingo")]),
    ],
)
def test_text_roles_read_from_real_cbs_rows(text, expected):
    assert _text_actors(text) == expected


def test_a_tackle_after_the_penalty_note_is_not_the_plays():
    text = (
        "A.Daniels scrambles for yards. Tackled by R.Fontenette at AUB 42. PENALTY on AUB-I.Miller Offensive "
        "Holding 10 yards accepted. No Play. Tackled by Z.Zed at AUB 30."
    )
    assert _text_actors(text) == [("tackler", "R. Fontenette"), ("penalized", "I. Miller")]


def test_the_accepted_foul_is_the_penalized_player():
    text = (
        "Pass incomplete intended for R.Wingo. PENALTY on UTEP-D.Thompson Defensive Pass Interference 1 yards "
        "declined. PENALTY on UTEP-J.Wilson Defensive Holding 2 yards accepted. No Play."
    )
    assert _penalized(text) == "J. Wilson"


def test_an_espn_keyed_caller_frame_does_not_replace_the_cbs_one(games):
    doc, built = games[-1]
    espn_keyed = pl.DataFrame(json.loads((FIX / "participants_401856682.json").read_text(encoding="utf-8")))
    adapted = _cbs_adapter(
        "cfb", OSU_TEX, SourceContext(idmap_row=OSU_TEX_ROW, payload=doc["cbs"], participants=espn_keyed)
    )
    assert adapted.participants.equals(built.participants)
    # ...while a row keyed into this game's own ids is the caller's to override
    first = built.participants["play_id"][0]
    override = pl.DataFrame({"game_id": [OSU_TEX], "play_id": [first], "rusher_player_name": ["Caller Name"]})
    adapted = _cbs_adapter(
        "cfb", OSU_TEX, SourceContext(idmap_row=OSU_TEX_ROW, payload=doc["cbs"], participants=override)
    )
    got = adapted.participants.filter(pl.col("play_id") == first)
    assert got["rusher_player_name"].to_list() == ["Caller Name"]
    assert adapted.participants.height == built.participants.height


def test_an_empty_game_yields_the_empty_schema():
    frame = _cbs_participants(OSU_TEX, [])
    assert frame.height == 0 and {"game_id", "play_id"} <= set(frame.columns)


def test_the_processor_reads_the_frame_offline(games, monkeypatch):
    """Through dispatch with the transports recorded: no request, receivers fill, ids stay null.

    Recorded rather than raised: the processor's roster fetch sits in an ``except Exception``, so
    a raising stub would be swallowed and a passed ``participants=`` frame that re-enabled the
    ESPN roster request (``join_participants=True``) would still look offline.
    """
    calls: list[tuple] = []

    def _record(*a, **k):
        calls.append(a)
        raise ConnectionError("offline")

    import sportsdataverse.cfb.cfb_game_rosters as rosters

    monkeypatch.setattr("sportsdataverse.cfb.cfb_pbp.download", _record)
    monkeypatch.setattr(rosters, "_game_roster_entries", _record)
    doc, adapted = games[0]
    game = _process_game(
        "cfb",
        int(doc["espn_event_id"]),
        source="cbs",
        fallthrough=False,
        payloads={"cbs": doc["cbs"]},
        idmap_row=doc["idmap_row"],
        odds_override={"gameSpread": 1.5, "overUnder": 50.5, "homeFavorite": True, "gameSpreadAvailable": True},
    )
    assert game.provenance["served"] == "cbs"
    assert calls == []
    frame = game.plays_frame
    completions = frame.filter(pl.col("text").str.contains("pass complete"))
    assert completions.height and completions["receiver_player_name"].null_count() == 0
    assert frame["sack_player_name"].drop_nulls().len() > 0
    ids = [c for c in frame.columns if c.endswith("_player_id")]
    assert all(frame[c].null_count() == frame.height for c in ids)


def test_foreign_game_participants_cannot_replace_a_matching_play_id(games):
    doc, built = games[-1]
    foreign = games[0][1].participants.head(1)
    assert foreign["game_id"][0] != OSU_TEX
    collision = foreign.with_columns(pl.lit(built.participants["play_id"][0]).alias("play_id"))
    adapted = _cbs_adapter(
        "cfb", OSU_TEX, SourceContext(idmap_row=OSU_TEX_ROW, payload=doc["cbs"], participants=collision)
    )
    assert adapted.participants.equals(built.participants)
