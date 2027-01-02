"""CBS -> ESPN-summary adapter: parity on a final, the in-progress path, the pre-GSIS era.

One test per gate class of the CBS evidence run
(``background-research/2026-09-17-football-sources-program/s2-cbs-nfl/``), on real trimmed
payloads only. The pinned floors are the values that run **observed**; they are never
lowered, and a regression below one is a failure, not a re-pin. **No test here reaches the
network**: every fetch path is either injected through ``payloads=`` or stubbed.
"""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.football.sources.contract import _validate_summary
from sportsdataverse.football.sources.dispatch import SourceUnavailable, _adapter_for, _process_game
from sportsdataverse.football.sources.parity import _compare_plays
from sportsdataverse.football.cbs_common import _parse_scoreboard
from sportsdataverse.nfl.cbs_pbp.game_id import _CARD_RE, CBS_SCOREBOARD_ABBRS, _resolve_cbs_game_id
from sportsdataverse.nfl.cbs_pbp.to_espn_summary import (
    CBS_TEAMS,
    _TEXT_ABBR_FIXES,
    _cbs_nfl_to_espn_summary,
    _norm_text,
)

CBS_FIX = Path(__file__).resolve().parents[1] / "fixtures" / "nfl_cbs"
ESPN_FIX = Path(__file__).resolve().parents[1] / "fixtures"

#: CLE @ JAX, 2026 week 1 -- the one game with a committed payload on both feeds.
CLE_JAX_ESPN_ID = 401872922
CLE_JAX_ROW = {
    "league": "nfl",
    "espn_event_id": str(CLE_JAX_ESPN_ID),
    "season": 2026,
    "season_type": 2,
    "week": 1,
    "kickoff_utc": "2026-09-13T17:00Z",
    "neutral_site": False,
    "home_espn_team_id": "30",
    "away_espn_team_id": "5",
    "cbs_game_id": "50029216",
    "nflverse_game_id": "2026_01_CLE_JAX",
}

#: Observed on 2026_01_CLE_JAX (154 ESPN rows, 138 CBS rows, 135 paired on the play id).
#: Floors, never re-pinned down.
PINNED = {
    "paired_share": 0.87,
    "agreement": {
        "type.id": 1.0,
        "type.text": 1.0,
        "type.abbreviation": 1.0,
        "start.down": 1.0,
        "start.distance": 1.0,
        "start.yardsToEndzone": 1.0,
        "start.yardLine": 1.0,
        "start.pos_team.id": 1.0,
        "start.posTeamTimeouts": 1.0,
        "period": 1.0,
        "homeScore": 1.0,
        "awayScore": 1.0,
        "rush": 1.0,
        "pass": 1.0,
        "sack": 1.0,
        "completion": 1.0,
        "int": 1.0,
        "td_play": 1.0,
        "penalty_flag": 1.0,
        "fg_made": 1.0,
        "yds_rushed": 1.0,
        "yds_receiving": 1.0,
        "yds_punted": 1.0,
        "drive.id": 1.0,
        "statYardage": 0.95,
    },
    "correlation": {"EP_start": 0.999, "EP_end": 0.999, "EPA": 0.999, "wp_before": 0.999, "wp_after": 0.999},
    "required_columns": ["type.id", "type.abbreviation", "start.yardsToEndzone", "drive.id"],
}


def _load(name: str = "2026_01_CLE_JAX.json.gz") -> dict:
    with gzip.open(CBS_FIX / name, "rt", encoding="utf-8") as fh:
        return json.load(fh)


def _bodies(payload: dict) -> tuple:
    return (
        payload["plays"]["plays"],
        (payload.get("drives") or {}).get("drives"),
        payload["scoreboard"]["scoreboard"],
    )


@pytest.fixture(scope="module")
def cle_jax_payload() -> dict:
    return _load()


@pytest.fixture(scope="module")
def cle_jax_summary(cle_jax_payload) -> tuple:
    plays, drives, scoreboard = _bodies(cle_jax_payload)
    return _cbs_nfl_to_espn_summary(plays, drives, scoreboard, CLE_JAX_ROW)


@pytest.fixture(scope="module")
def cle_jax_pair(cle_jax_payload):
    """Both paths through the unmodified processor, same id-map row (two pipeline runs)."""
    espn = json.loads((ESPN_FIX / f"summary_{CLE_JAX_ESPN_ID}.json").read_text(encoding="utf-8"))
    reference = _process_game(
        "nfl", CLE_JAX_ESPN_ID, source="espn", fallthrough=False, payloads={"espn": espn}, idmap_row=CLE_JAX_ROW
    )
    candidate = _process_game(
        "nfl",
        CLE_JAX_ESPN_ID,
        source="cbs",
        fallthrough=False,
        payloads={"cbs": cle_jax_payload},
        idmap_row=CLE_JAX_ROW,
    )
    return reference, candidate


# --------------------------------------------------------------------------- gate 1: finals


def test_finals_parity_against_the_real_espn_summary(cle_jax_pair):
    reference, candidate = cle_jax_pair
    assert candidate.provenance["served"] == "cbs"
    report = _compare_plays(
        reference.plays_frame,
        candidate.plays_frame,
        columns=tuple(PINNED["agreement"]) + tuple(PINNED["correlation"]),
    )
    assert report.check(PINNED) == []


def test_dispatch_resolves_the_cbs_source(cle_jax_payload):
    assert _adapter_for("nfl", "cbs") is not None
    processed = _process_game(
        "nfl",
        CLE_JAX_ESPN_ID,
        source="cbs",
        fallthrough=False,
        payloads={"cbs": cle_jax_payload},
        idmap_row=CLE_JAX_ROW,
    )
    assert processed.provenance["served"] == "cbs"
    assert processed.provenance["native_ids"]["cbs_game_id"] == "50029216"
    assert processed.provenance["native_ids"]["cbs_game_id_source"] == "payload"
    # the source's own consensus line reached the processor, not the 2.5 / 55.5 default
    assert processed.provenance["odds"]["default"] is False


def test_contract_and_gop_fields(cle_jax_summary):
    summary, _notes = cle_jax_summary
    report = _validate_summary(summary, "nfl")
    assert report.missing == [] and report.invalid == [] and report.gop_missing == []
    plays = [p for d in summary["drives"]["previous"] for p in d["plays"]]
    # Game on Paper bracket-reads type.id / type.text / type.abbreviation (python/app.py:204-208)
    assert all("id" in p["type"] and "text" in p["type"] and "abbreviation" in p["type"] for p in plays)
    assert all(p["type"]["id"] and p["type"]["text"] for p in plays)
    header = summary["header"]["competitions"][0]
    # no invented club label: the mascot is never empty (an empty one matches every Timeout row)
    assert [c["team"]["abbreviation"] for c in header["competitors"]] == ["JAX", "CLE"]
    assert all(c["team"]["name"] for c in header["competitors"])


# ------------------------------------------------ the two rules with a mutation check


def test_reversed_text_keeps_only_the_ruling(cle_jax_summary):
    """CBS keeps the whole overturned narrative; only the text after ``was REVERSED.`` stands.

    Mutated out (keep CBS's ``description`` verbatim), the overturned fumble is read back as
    a real one: ``_norm_text`` leaves ``FUMBLES`` / ``RECOVERED by`` in the text and the
    assertion below fails on the reversal play.
    """
    summary, _ = cle_jax_summary
    plays = [p for d in summary["drives"]["previous"] for p in d["plays"]]
    reversed_plays = [p for p in plays if p["id"].endswith("3130")]
    assert reversed_plays, "fixture has no replay reversal"
    assert not any("FUMBLES" in p["text"] or "REVERSED" in p["text"] for p in reversed_plays)
    assert "D.Watson scrambles left end to JAX 22 for 7 yards" in reversed_plays[0]["text"]
    # the rule itself, in isolation: the ruling that stands is the tail
    text = "A FUMBLES. B RECOVERED. the play was REVERSED. 4-D.Watson scrambles."
    assert _norm_text(text, _TEXT_ABBR_FIXES) == "D.Watson scrambles."
    # idempotent on text with no reversal, and jersey-prefix stripping does not eat a score
    assert (
        _norm_text("39-C.Little kicks 62 yards from JAC 35.", _TEXT_ABBR_FIXES)
        == "C.Little kicks 62 yards from JAX 35."
    )


def test_pat_is_folded_into_its_touchdown(cle_jax_summary):
    """No standalone PAT row; the try's text and its point ride on the touchdown play.

    Mutated out (emit ``PointAfterTouchdown`` as its own row), the touchdown's score step is
    6 rather than 7 and a bare "extra point is GOOD" row appears -- both assertions fail.
    """
    summary, _ = cle_jax_summary
    plays = [p for d in summary["drives"]["previous"] for p in d["plays"]]
    assert not any(p["text"].lower().startswith("extra point") for p in plays)
    touchdowns = [p for p in plays if "pointAfterAttempt" in p]
    assert touchdowns, "fixture has no touchdown with a try"
    assert all(p["type"]["abbreviation"] == "TD" for p in touchdowns)
    for play in touchdowns:
        index = plays.index(play)
        before = plays[index - 1] if index else {"homeScore": 0, "awayScore": 0}
        step = (play["homeScore"] - before["homeScore"]) + (play["awayScore"] - before["awayScore"])
        assert step == 6 + play["pointAfterAttempt"]["value"], play["id"]


def test_the_pat_anchors_on_its_touchdown_not_on_the_previous_row():
    """A stoppage between the touchdown and the try must not take the ``pointAfterAttempt``."""
    payload = _load()
    plays, drives, scoreboard = _bodies(payload)
    ordered = sorted(plays, key=lambda p: int(p["id"]))
    try_index = next(
        i for i, p in enumerate(ordered) if (p["subplays"]["subplay"] or [{}])[0].get("type") == "PointAfterTouchdown"
    )
    # splice a penalty-only row in between, exactly the shape that sits between a touchdown
    # and its try on 735 of the 30,279 PAT rows in nfl-raw
    filler = json.loads(json.dumps(ordered[try_index - 1]))
    filler["id"] = str(int(ordered[try_index]["id"]) - 1)
    filler["score_on_play"], filler["score_type"] = "No", None
    filler["subplays"]["subplay"] = [
        {
            "type": "Penalty",
            "order": "1",
            "penalty": {
                "yards_to_endzone": "2",
                "yards_on_play": "5",
                "team_penalized": filler["team_in_possession"],
                "team_in_possession": filler["team_in_possession"],
            },
        }
    ]
    filler["description"] = "PENALTY on CLE-54-S.Williams Neutral Zone Infraction 5 yards enforced at JAC 2 - No Play."
    summary, _ = _cbs_nfl_to_espn_summary(
        ordered[:try_index] + [filler] + ordered[try_index:], drives, scoreboard, CLE_JAX_ROW
    )
    spliced = [p for d in summary["drives"]["previous"] for p in d["plays"] if p["id"].endswith(filler["id"])]
    assert spliced and "pointAfterAttempt" not in spliced[0]
    holder = [p for d in summary["drives"]["previous"] for p in d["plays"] if "pointAfterAttempt" in p]
    assert all(p["type"]["abbreviation"] == "TD" for p in holder)


def test_a_drives_first_snap_takes_its_frame_from_the_drive_chart():
    """CBS can state a change-of-possession row backwards, and the drive chart says so.

    The shape is the real 2026-09-14 KC @ DEN row that tripped the nightly parity harness
    (``h1-parity/triage-401872931``): a punt downed at the KC 3, and CBS's next play row --
    the first of KC's drive -- says ``side DEN / yardline 3 / yards_to_endzone 3 /
    distance Goal`` while its own drive chart says the drive started at ``KC 3``. It is the
    first play of a drive, so ``_choose_frame`` had no earlier play of that drive to vote
    with and kept CBS's 3: KC first-and-goal on the DEN 3 instead of its own 3, EP 6.22 vs
    0.08, and the punt before it inherits the spot as its end state (EP_start r .9586 over
    the game, below the .97 floor; .9995 with the drive chart seeding the vote).
    """
    from sportsdataverse.nfl.cbs_pbp.to_espn_summary import _drive_start_spot

    payload = _load()
    plays, drives, scoreboard = _bodies(payload)
    drives = json.loads(json.dumps(drives))
    turnover_drive = next(d for d in drives if d["id"] == "2")
    turnover_drive["starting_yardline"] = "JAC 3"  # the drive chart, in club terms
    ordered = sorted(plays, key=lambda p: int(p["id"]))
    first = json.loads(json.dumps(next(p for p in ordered if p["id"] == turnover_drive["starting_play_id"])))
    # ... and the play row for the same snap, stated in the other club's frame
    first["side"], first["yardline"], first["down"], first["distance"] = "CLE", "3", "1", "Goal"
    first["description"] = (
        "16-T.Lawrence pass deep middle intended for 1-B.Thomas INTERCEPTED by 22-D.Ward at JAC 29. "
        "22-D.Ward to JAC 5 for 24 yards."
    )
    first["subplays"]["subplay"] = [
        {"type": "IncompletePass", "order": "1", "incomplete_pass": {"yards_to_endzone": "3", "yards_on_play": "24"}},
        {
            "type": "InterceptionReturn",
            "order": "2",
            "interception_return": {"yards_to_endzone": "3", "yards_on_play": "24", "team_in_possession": "434"},
        },
    ]
    spliced = [p for p in ordered if p["id"] != first["id"]] + [first]

    summary, _ = _cbs_nfl_to_espn_summary(spliced, drives, scoreboard, CLE_JAX_ROW)
    row = next(p for d in summary["drives"]["previous"] for p in d["plays"] if p["id"].endswith(first["id"]))
    assert row["start"]["yardsToEndzone"] == 97, row["start"]
    # "Goal" is stated in the frame that was just flipped away, so it cannot survive it
    assert row["start"]["distance"] == 10, row["start"]

    # without the drive chart there is nothing to vote with and CBS's frame stands: this is
    # the pre-fix output, pinned so the seed cannot be removed silently
    no_chart, _ = _cbs_nfl_to_espn_summary(spliced, None, scoreboard, CLE_JAX_ROW)
    kept = next(p for d in no_chart["drives"]["previous"] for p in d["plays"] if p["id"].endswith(first["id"]))
    assert kept["start"]["yardsToEndzone"] == 3, kept["start"]

    assert _drive_start_spot("KC 3", frozenset({"KC"})) == 97  # own side
    assert _drive_start_spot("KC 3", frozenset({"DEN"})) == 3  # the opponent's
    assert _drive_start_spot("50", frozenset({"KC"})) == 50  # midfield carries no club
    assert _drive_start_spot(None, frozenset({"KC"})) is None


def test_timeouts_are_synthesized_and_an_implausible_drop_is_ignored(cle_jax_summary):
    """CBS emits no admin row; a decrement of exactly 1 is a timeout, a bigger one is a glitch."""
    summary, notes = cle_jax_summary
    plays = [p for d in summary["drives"]["previous"] for p in d["plays"]]
    timeouts = [p for p in plays if p["type"]["text"] == "Timeout"]
    assert len(timeouts) == 3, [p["text"] for p in timeouts]
    assert all(p["homeTimeoutCalled"] or p["awayTimeoutCalled"] for p in timeouts)
    assert all(p["start"]["down"] == 0 for p in plays if p["type"]["text"].startswith("End"))
    assert any("implausible timeouts-remaining drops" in n for n in notes)


def test_a_sack_spot_is_read_from_the_text_not_from_cbs():
    """CBS states where a sack ENDED, from 2024 in the defense's frame; the text states the snap.

    Measured over the 26-game capture: 24 sack rows (15 of 16 in 2025, 8 of 30 in 2024) came
    out 3-63 yards from ESPN's own spot, worth up to 7.5 EPA on the sack and the same again on
    the play before it, whose end state is the sack's start.
    """
    from sportsdataverse.nfl.cbs_pbp.to_espn_summary import _sack_to_endzone

    payload = _load()
    plays, drives, scoreboard = _bodies(payload)
    ordered = sorted(plays, key=lambda p: int(p["id"]))
    # the real 2025 week 2 NYG @ DAL shape, on this game's visitor: a snap 77 yards out,
    # sacked back to the offense's own 14, and CBS states "14" -- the post-play spot in the
    # defense's frame.
    victim = next(p for p in ordered if (p["subplays"]["subplay"] or [{}])[0].get("type") == "Rush")
    sack = json.loads(json.dumps(victim))
    sack["id"] = str(int(victim["id"]) + 1)
    sack["score_on_play"], sack["score_type"] = "No", None
    sack["down"], sack["distance"] = "2", "10"
    sack["description"] = "3-R.Wilson sacked at CLE 14 for -9 yards (95-K.Clark)."
    sack["subplays"]["subplay"] = [
        {"type": "Sack", "order": "1", "sack": {"yards_to_endzone": "14", "yards_on_play": "-9"}}
    ]
    summary, _ = _cbs_nfl_to_espn_summary(
        [p for p in ordered if p["id"] != sack["id"]] + [sack], drives, scoreboard, CLE_JAX_ROW
    )
    row = next(
        p
        for d in summary["drives"]["previous"]
        for p in d["plays"]
        if p["id"].endswith(sack["id"]) and p["text"].startswith("R.Wilson sacked")
    )
    # the ball ended on the offense's own 14 -> 86 to go; it was snapped 9 yards closer
    assert row["start"]["yardsToEndzone"] == 77, row["start"]
    # and the function itself, on both framings and on a zero-yard sack
    assert _sack_to_endzone("D.Prescott sacked at DAL 29 for -9 yards (90-E.Garcia).", frozenset({"DAL"})) == 62
    assert _sack_to_endzone("D.Prescott sacked at NYG 33 for -8 yards.", frozenset({"DAL"})) == 25
    assert _sack_to_endzone("T.Taylor sacked ob at NYJ 39 for 0 yards.", frozenset({"NYJ"})) == 61
    assert _sack_to_endzone("J.Allen scrambles for 5 yards.", frozenset({"BUF"})) is None


def test_a_regulation_game_ends_on_a_clock_stoppage_row():
    """The last synthesized admin row must be "End of Game", which the processor neutralizes.

    "End of Regulation" is in neither ``_CLOCK_STOPPAGE`` nor ``model_vars.clock_stoppage_vec``,
    so typing a regulation finish that way makes the row a scrimmage play: it takes an end
    state of its own, the last real play of the game takes *its* ``down = 0`` start as an end
    state, and its EPA leaks into the team aggregates.
    """
    from sportsdataverse.nfl.model_vars import clock_stoppage_vec

    payload = _load()
    plays, drives, scoreboard = _bodies(payload)
    summary, _ = _cbs_nfl_to_espn_summary(plays, drives, scoreboard, CLE_JAX_ROW)
    rows = [p for d in summary["drives"]["previous"] for p in d["plays"]]
    ends = [p["type"]["text"] for p in rows if p["type"]["text"].startswith("End")]
    assert ends and ends[-1] == "End of Game", ends
    assert all(text in clock_stoppage_vec for text in ends), ends


# ---------------------------------------------------------------- gate 2: in progress


@pytest.mark.parametrize("keep", [20, 70, 120])
def test_an_in_progress_payload_serves_an_open_drive(cle_jax_payload, keep):
    payload = json.loads(json.dumps(cle_jax_payload))
    ordered = sorted(payload["plays"]["plays"], key=lambda p: int(p["id"]))[:keep]
    payload["plays"]["plays"] = ordered
    open_drive = int(ordered[-1]["drive_id"])
    payload["drives"]["drives"] = [d for d in payload["drives"]["drives"] if int(d["id"]) <= open_drive]
    payload["drives"]["drives"][-1]["result"] = None
    status = payload["scoreboard"]["scoreboard"]["game_status"]
    status["status"], status["quarter"] = "INPROGRESS", ordered[-1]["quarter"]
    processed = _process_game(
        "nfl", CLE_JAX_ESPN_ID, source="cbs", fallthrough=False, payloads={"cbs": payload}, idmap_row=CLE_JAX_ROW
    )
    assert processed.provenance["served"] == "cbs"
    assert processed.provenance["contract"]["ok"]
    assert processed.plays_frame.height > 0
    assert processed.plays_frame["type.text"].null_count() == 0
    assert any("in progress" in n for n in processed.provenance["notes"])


def test_the_open_drive_carries_no_invented_outcome(cle_jax_payload):
    payload = json.loads(json.dumps(cle_jax_payload))
    ordered = sorted(payload["plays"]["plays"], key=lambda p: int(p["id"]))[:70]
    payload["plays"]["plays"] = ordered
    open_drive = int(ordered[-1]["drive_id"])
    payload["drives"]["drives"] = [d for d in payload["drives"]["drives"] if int(d["id"]) <= open_drive]
    payload["drives"]["drives"][-1]["result"] = None
    payload["scoreboard"]["scoreboard"]["game_status"]["status"] = "INPROGRESS"
    plays, drives, scoreboard = _bodies(payload)
    summary, _ = _cbs_nfl_to_espn_summary(plays, drives, scoreboard, CLE_JAX_ROW)
    assert "current" in summary["drives"]
    assert summary["drives"]["current"]["displayResult"] is None
    assert summary["drives"]["current"]["result"] is None
    assert summary["header"]["competitions"][0]["status"]["type"]["completed"] is False


# --------------------------------------------------------- the CBS game id resolution


@pytest.fixture(autouse=True)
def _clear_scoreboard_cache():
    """The page cache is per process and would leak between tests (and across a stub)."""
    from sportsdataverse.football.cbs_common import _PAGE_CACHE, _PAGE_MISSES

    _PAGE_CACHE.clear()
    _PAGE_MISSES.clear()
    yield
    _PAGE_CACHE.clear()
    _PAGE_MISSES.clear()


def _stub_transport(html: str):
    class _Resp:
        text = html

    def transport(url, **kwargs):
        transport.urls.append(url)
        return _Resp()

    transport.urls = []
    return transport


def test_the_cbs_game_id_comes_from_the_week_scoreboard():
    html = (CBS_FIX / "scoreboard_2026_regular_16_cards.html").read_text(encoding="utf-8")
    assert len(_parse_scoreboard(html, _CARD_RE)) == 6
    transport = _stub_transport(html)
    # HOU (34) at PHI (21), 2026 week 16 -- the new Next.js markup carries no enhanced flag
    cbs_id, provenance = _resolve_cbs_game_id(
        2026, 2, 16, "21", "34", kickoff_utc="2026-12-24T18:00Z", transport=transport
    )
    assert cbs_id == "50029387"
    assert provenance["enhanced"] is None
    assert transport.urls == ["https://www.cbssports.com/nfl/scoreboard/2026/regular/16/"]


def test_preseason_uses_the_pre_segment_without_offsetting_the_week():
    transport = _stub_transport("")
    assert _resolve_cbs_game_id(2026, 1, 2, "21", "34", transport=transport)[0] is None
    assert transport.urls == ["https://www.cbssports.com/nfl/scoreboard/2026/pre/2/"]


def test_an_unresolvable_game_returns_none_rather_than_inventing_an_id():
    transport = _stub_transport("<html></html>")
    cbs_id, provenance = _resolve_cbs_game_id(2019, 2, 1, "18", "34", transport=transport)
    assert cbs_id is None and provenance["how"] == "unresolved"


def test_the_adapter_hands_over_when_the_id_cannot_be_resolved(monkeypatch):
    from sportsdataverse.nfl.cbs_pbp import game_id as game_id_module
    from sportsdataverse.nfl.cbs_pbp import to_espn_summary as adapter_module

    monkeypatch.setattr(game_id_module, "_resolve_cbs_game_id", lambda *a, **k: (None, {"how": "unresolved"}))
    monkeypatch.setattr(adapter_module, "_fetch_cbs_game", lambda *a, **k: pytest.fail("must not fetch"))
    row = {k: v for k, v in CLE_JAX_ROW.items() if k != "cbs_game_id"}
    adapter = _adapter_for("nfl", "cbs")

    class _Ctx:
        idmap_row = row
        payload = None
        participants = None
        odds_override = None

    with pytest.raises(SourceUnavailable):
        adapter("nfl", CLE_JAX_ESPN_ID, _Ctx())


def test_a_green_but_empty_napi_body_hands_over():
    """NAPI answers an absent resource with HTTP 200 + a ``warnings`` envelope, never a 404."""
    adapter = _adapter_for("nfl", "cbs")

    class _Ctx:
        idmap_row = CLE_JAX_ROW
        payload = {
            "cbs_game_id": "50029216",
            "plays": {"warnings": [{"code": 404, "message": "No scoring plays data for that game."}]},
            "scoreboard": {},
            "drives": None,
            "odds": None,
        }
        participants = None
        odds_override = None

    with pytest.raises(SourceUnavailable, match="carries no plays"):
        adapter("nfl", CLE_JAX_ESPN_ID, _Ctx())


def test_the_new_markup_cards_carry_their_team_ids_and_enhanced_is_unknown():
    """The Next.js card names each side's CBS team id in its ``away`` / ``home`` object. The alternate-data
    crosswalk pairs teams on these ids, so losing them unmatches every game of the season."""
    html = (CBS_FIX / "scoreboard_2026_regular_16_cards.html").read_text(encoding="utf-8")
    cards = _parse_scoreboard(html, _CARD_RE)
    assert len(cards) == 6
    assert all(c["enhanced"] is None for c in cards)
    for card in cards:
        for side in ("away", "home"):
            assert CBS_TEAMS[card[f"{side}_cbs_team_id"]][0] in _espn_ids(card[side])
    assert (cards[0]["away"], cards[0]["away_cbs_team_id"]) == ("HOU", "247415")
    assert (cards[0]["home"], cards[0]["home_cbs_team_id"]) == ("PHI", "425")


def test_a_card_without_its_team_objects_gets_no_id_from_the_rest_of_the_page():
    html = (CBS_FIX / "scoreboard_2026_regular_16_cards.html").read_text(encoding="utf-8")
    html = html.replace('\\"away\\":{', '\\"visitor\\":{').replace('\\"home\\":{', '\\"host\\":{')
    html += '<img src="team-logos/alt/429.svg"><img src="team-logos/alt/413.svg">'
    cards = _parse_scoreboard(html, _CARD_RE)
    assert len(cards) == 6
    assert all(c["away_cbs_team_id"] is None and c["home_cbs_team_id"] is None for c in cards)


def test_a_card_missing_one_team_object_does_not_borrow_the_next_cards_id():
    html = (CBS_FIX / "scoreboard_2026_regular_16_cards.html").read_text(encoding="utf-8")
    original = _parse_scoreboard(html, _CARD_RE)
    html = html.replace('\\"away\\":{', '\\"visitor\\":{', 1)
    cards = _parse_scoreboard(html, _CARD_RE)
    assert len(cards) == len(original) == 6
    assert cards[0]["away_cbs_team_id"] is None
    assert cards[0]["home_cbs_team_id"] == "425"
    assert cards[1:] == original[1:]


def _espn_ids(club: str) -> list:
    return [espn_id for espn_id, codes in CBS_SCOREBOARD_ABBRS.items() if club in codes]


def _flight_card(cbs_id: str, away: str, home: str, date: str = "20260913") -> str:
    r"""One React-flight ``\"id\":\"…\",\"abbrev\":\"NFL_…@…\"`` window the card regex reads."""
    return f'\\"id\\":\\"{cbs_id}\\",\\"abbrev\\":\\"NFL_{date}_{away}@{home}\\"'


def test_an_id_abbrev_pair_for_other_teams_on_the_page_is_ignored():
    """Specificity: the committed fixture was trimmed to the game windows, so it cannot prove the
    regex rejects a non-game pair. Build a page that also carries an id+abbrev-shaped pair for a
    DIFFERENT matchup (a related-games rail / other card) and confirm CLE@JAX still resolves to its
    own id -- an extra pair for other clubs never displaces the real one."""
    html = f"<div>{_flight_card('50029300', 'BUF', 'NYJ')}</div><div>{_flight_card('50029216', 'CLE', 'JAC')}</div>"
    transport = _stub_transport(html)
    # JAX (30) at home vs CLE (5); CBS spells Jacksonville JAC. No kickoff -> club-only match.
    cbs_id, _ = _resolve_cbs_game_id(2026, 2, 1, "30", "5", transport=transport)
    assert cbs_id == "50029216"


def test_two_different_ids_for_one_matchup_hand_over_rather_than_bind_a_wrong_id():
    """The load-bearing safety net for the trimmed fixture: if the full page ever carried a second
    id+abbrev pair for the SAME clubs with a DIFFERENT id (a widget / article id the regex also
    matches), ``_match_card`` sees two distinct ids and returns None, so the adapter hands over --
    it never silently binds the wrong game's id. Mutation check: drop the distinct-id guard in
    ``cbs_common._match_card`` and this goes green on a wrong id."""
    html = f"<div>{_flight_card('50029216', 'CLE', 'JAC')}</div><div>{_flight_card('98765432', 'CLE', 'JAC')}</div>"
    transport = _stub_transport(html)
    cbs_id, provenance = _resolve_cbs_game_id(2026, 2, 1, "30", "5", transport=transport)
    assert cbs_id is None and provenance["how"] == "unresolved"


def test_one_matchup_rendered_twice_with_the_same_id_still_resolves():
    """The flip side: a page that renders the same game twice (grid card + game-of-week module),
    both carrying the same id, is one game -- the distinct-id count is 1, so it resolves normally."""
    html = f"<div>{_flight_card('50029216', 'CLE', 'JAC')}</div><section>{_flight_card('50029216', 'CLE', 'JAC')}</section>"
    transport = _stub_transport(html)
    cbs_id, _ = _resolve_cbs_game_id(2026, 2, 1, "30", "5", transport=transport)
    assert cbs_id == "50029216"


# ------------------------------------------------- failure provenance (task 3.5: B-L53, B-L56)
def test_a_failed_scoreboard_page_is_retried_after_a_while_not_remembered_as_no_cards(monkeypatch):
    """A dead connection or a 503 after retries (download() hands back the last response) is
    skipped for a few minutes -- a burst of games must not re-bill a dead page -- and then read
    again, so one bad minute cannot switch CBS id lookup off for the life of a worker."""
    import types

    from sportsdataverse.football import cbs_common

    clock = [1000.0]
    monkeypatch.setattr(cbs_common, "time", types.SimpleNamespace(monotonic=lambda: clock[0]))
    html = (CBS_FIX / "scoreboard_2026_regular_16_cards.html").read_text(encoding="utf-8")

    class _Resp:
        def __init__(self, status, text):
            self.status_code, self.text = status, text

    answers = [ConnectionError("reset"), _Resp(503, "<html>busy</html>"), _Resp(200, html)]
    urls = []

    def transport(url, **kwargs):
        urls.append(url)
        answer = answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    def resolve():
        # HOU (34) at PHI (21), 2026 week 16
        return _resolve_cbs_game_id(2026, 2, 16, "21", "34", transport=transport)[0]

    assert resolve() is None  # connection reset
    assert resolve() is None and len(urls) == 1  # inside the window: not re-read
    clock[0] += cbs_common._FAILURE_TTL_SECONDS
    assert resolve() is None and len(urls) == 2  # 503
    clock[0] += cbs_common._FAILURE_TTL_SECONDS
    assert resolve() == "50029387" and len(urls) == 3


@pytest.mark.parametrize("missing", ["404", "empty"])
def test_an_unpublished_scoreboard_page_is_retried_after_the_timeout(monkeypatch, missing):
    """A playoff page can appear after a worker's first lookup; a miss must expire."""
    import types

    from sportsdataverse.errors import NoDataError
    from sportsdataverse.football import cbs_common

    clock = [1000.0]
    monkeypatch.setattr(cbs_common, "time", types.SimpleNamespace(monotonic=lambda: clock[0]))
    html = (CBS_FIX / "scoreboard_2026_regular_16_cards.html").read_text(encoding="utf-8")
    urls = []

    def transport(url, **kwargs):
        urls.append(url)
        if len(urls) == 1:
            if missing == "404":
                raise NoDataError("404")
            return types.SimpleNamespace(text="")
        return types.SimpleNamespace(text=html)

    def resolve():
        return _resolve_cbs_game_id(2026, 2, 16, "21", "34", transport=transport)[0]

    assert resolve() is None
    assert resolve() is None and len(urls) == 1
    clock[0] += cbs_common._FAILURE_TTL_SECONDS
    assert resolve() == "50029387" and len(urls) == 2
    assert resolve() == "50029387" and len(urls) == 2


def test_a_failed_optional_resource_raises_instead_of_reading_as_absent(monkeypatch):
    import sportsdataverse.providers.cbs.cbs_napi as napi
    from sportsdataverse.errors import AssetFetchError, NoDataError
    from sportsdataverse.football.cbs_common import _fetch_cbs_game

    def raiser(exc):
        def getter(*a, **k):
            raise exc

        return getter

    monkeypatch.setattr(napi, "cbs_game_scoring_plays", lambda *a, **k: {"plays": []})
    monkeypatch.setattr(napi, "cbs_game_scoring_scoreboard", lambda *a, **k: {"scoreboard": {}})
    monkeypatch.setattr(napi, "cbs_game_scoring_drives", raiser(NoDataError("404")))
    assert _fetch_cbs_game("1", optional=("drives",))["drives"] is None  # CBS says absent
    monkeypatch.setattr(napi, "cbs_game_scoring_drives", raiser(AssetFetchError("429")))
    with pytest.raises(AssetFetchError):
        _fetch_cbs_game("1", optional=("drives",))


@pytest.mark.parametrize(
    ("odds_override", "idmap_line", "optional"),
    [
        (None, {}, ("drives", "odds")),
        ({"gameSpread": 3.0}, {}, ("drives",)),
        # the common production path: the id-map row carries the nflverse closing line
        (None, {"spread_line": 3.5, "total_line": 47.5}, ("drives",)),
    ],
)
def test_a_known_line_skips_the_cbs_odds_fetch(monkeypatch, odds_override, idmap_line, optional):
    """A failed (non-404) odds fetch raises, so it is not asked for when the caller already has the line."""
    from sportsdataverse.nfl.cbs_pbp import to_espn_summary as adapter_module

    asked = []
    monkeypatch.setattr(adapter_module, "_fetch_cbs_game", lambda gid, optional: asked.append(optional) or {})
    adapter = _adapter_for("nfl", "cbs")

    class _Ctx:
        idmap_row = {**CLE_JAX_ROW, **idmap_line}
        payload = None
        participants = None

    _Ctx.odds_override = odds_override
    with pytest.raises(SourceUnavailable, match="no plays"):
        adapter("nfl", CLE_JAX_ESPN_ID, _Ctx())
    assert asked == [optional]


def test_a_float_id_map_row_adapts_exactly_like_the_text_row(cle_jax_payload, cle_jax_summary):
    """B-GB-22: a pandas-built id-map row carries float ids; ``str`` sent ``"401856682.0"``, which matches no ESPN id."""
    floats = {
        **CLE_JAX_ROW,
        **{k: float(CLE_JAX_ROW[k]) for k in ("espn_event_id", "home_espn_team_id", "away_espn_team_id")},
    }
    adapted = _cbs_nfl_to_espn_summary(*_bodies(cle_jax_payload), floats)[0]
    assert adapted["header"]["id"] == CLE_JAX_ROW["espn_event_id"]
    assert json.dumps(adapted, sort_keys=True) == json.dumps(cle_jax_summary[0], sort_keys=True)


def test_a_float_id_map_row_looks_the_cbs_game_up_by_integer_team_ids(monkeypatch):
    """B-GB-22: the week-scoreboard lookup got ``"30.0"`` / ``"5.0"``, which match no CBS card."""
    from sportsdataverse.nfl.cbs_pbp import game_id as game_id_module

    seen = []

    def resolve(season, season_type, week, home, away, **kwargs):
        seen.append((home, away))
        return None, {"how": "unresolved"}

    monkeypatch.setattr(game_id_module, "_resolve_cbs_game_id", resolve)
    row = {k: v for k, v in CLE_JAX_ROW.items() if k != "cbs_game_id"}
    floats = {
        **row,
        "home_espn_team_id": float(row["home_espn_team_id"]),
        "away_espn_team_id": float(row["away_espn_team_id"]),
    }

    class _Ctx:
        idmap_row = floats
        payload = None
        participants = None
        odds_override = None

    with pytest.raises(SourceUnavailable):
        _adapter_for("nfl", "cbs")("nfl", CLE_JAX_ESPN_ID, _Ctx())
    assert seen == [(row["home_espn_team_id"], row["away_espn_team_id"])]


#: How a pandas-built id-map row carries a missing team id: NaN is truthy, ``pandas.NA`` raises on truthiness.
_MISSING_IDS = pytest.mark.parametrize(
    "missing", [float("nan"), __import__("pandas").NA, None, ""], ids=["nan", "pd_na", "none", "blank"]
)


@_MISSING_IDS
def test_a_missing_team_id_is_backfilled_before_the_cbs_lookup(missing, monkeypatch):
    """CodeRabbit PRRT_..Swdt: a NaN id skipped the schedule backfill (truthy) and reached the CBS
    lookup / summary as ""; ``pandas.NA`` raised TypeError."""
    from sportsdataverse.nfl.cbs_pbp import game_id as game_id_module
    from sportsdataverse.nfl.shield_pbp import to_espn_summary as shield_module

    seen = []
    monkeypatch.setattr(
        game_id_module, "_resolve_cbs_game_id", lambda *a, **k: seen.append(a[3:5]) or (None, {"how": "unresolved"})
    )
    home = CLE_JAX_ROW["home_espn_team_id"]
    monkeypatch.setattr(shield_module, "_idmap_row_from_schedule", lambda espn_id: {"home_espn_team_id": home})
    row = {k: v for k, v in CLE_JAX_ROW.items() if k != "cbs_game_id"}

    class _Ctx:
        idmap_row = {**row, "home_espn_team_id": missing}
        payload = None
        participants = None
        odds_override = None

    with pytest.raises(SourceUnavailable):
        _adapter_for("nfl", "cbs")("nfl", CLE_JAX_ESPN_ID, _Ctx())
    assert seen == [(home, CLE_JAX_ROW["away_espn_team_id"])]


def test_the_summary_refuses_a_missing_team_id(cle_jax_payload):
    row = {**CLE_JAX_ROW, "home_espn_team_id": float("nan")}
    with pytest.raises(ValueError, match="states no ESPN team ids"):
        _cbs_nfl_to_espn_summary(*_bodies(cle_jax_payload), row)


@_MISSING_IDS
def test_a_missing_team_id_without_a_schedule_row_hands_over(missing, monkeypatch):
    from sportsdataverse.nfl.cbs_pbp import game_id as game_id_module
    from sportsdataverse.nfl.shield_pbp import to_espn_summary as shield_module

    monkeypatch.setattr(game_id_module, "_resolve_cbs_game_id", lambda *a, **k: pytest.fail("no lookup without ids"))
    monkeypatch.setattr(shield_module, "_idmap_row_from_schedule", lambda espn_id: None)

    class _Ctx:
        idmap_row = {**{k: v for k, v in CLE_JAX_ROW.items() if k != "cbs_game_id"}, "home_espn_team_id": missing}
        payload = None
        participants = None
        odds_override = None

    with pytest.raises(SourceUnavailable, match="no ESPN team ids"):
        _adapter_for("nfl", "cbs")("nfl", CLE_JAX_ESPN_ID, _Ctx())


def test_a_cbs_foul_keeps_its_type_without_espns_commas(cle_jax_pair):
    # CBS prints "PENALTY on CLE-54-S.Williams Neutral Zone Infraction 5 yards enforced ..." (or with " - "
    # separators); the adapter restores ESPN's commas, so every foul ESPN types keeps its type on the CBS path, and
    # the first-down / series rules that read the foul between its commas agree with ESPN too
    from sportsdataverse.nfl.cbs_pbp.to_espn_summary import _gsis_penalty_commas

    reference, candidate = cle_jax_pair
    paired = reference.plays_frame.join(candidate.plays_frame, on="id", suffix="__cbs")
    fouls = paired.filter(pl.col("penalty_type").is_not_null())
    assert fouls.height == 15
    assert fouls["penalty_type__cbs"].equals(fouls["penalty_type"].alias("penalty_type__cbs"))
    for col in ("first_down_penalty", "series"):
        assert (paired[col] == paired[f"{col}__cbs"]).fill_null(False).all(), col
    rewrites = {
        "PENALTY on BUF-B.Chubb - Roughing the Passer - 15 yards - enforced at BUF 47 - No Play.": "PENALTY on "
        "BUF-B.Chubb, Roughing the Passer, 15 yards, enforced at BUF 47 - No Play.",
        "PENALTY on DET-A.St. Brown Unnecessary Roughness 15 yards enforced at DET 30.": "PENALTY on DET-A.St. Brown, "
        "Unnecessary Roughness, 15 yards, enforced at DET 30.",
        # a suffix and a two-word surname stay in the name (2018-21)
        "PENALTY on CHI-C.Leno Jr False Start 5 yards enforced at CHI 30.": "PENALTY on CHI-C.Leno Jr, False Start, "
        "5 yards, enforced at CHI 30.",
        "PENALTY on DET-R.Jean Francois Unnecessary Roughness 15 yards enforced at DET 30.": "PENALTY on DET-R.Jean "
        "Francois, Unnecessary Roughness, 15 yards, enforced at DET 30.",
        "PENALTY on DAL-L.Vander Esch Defensive Holding 5 yards enforced at DAL 20.": "PENALTY on DAL-L.Vander Esch, "
        "Defensive Holding, 5 yards, enforced at DAL 20.",
        # 2021's "accepted" wording, and its "DAL-DAL" team foul
        "PENALTY on TB-P.O'Connor Offensive Holding 10 yards accepted. No Play.": "PENALTY on TB-P.O'Connor, Offensive "
        "Holding, 10 yards, enforced. No Play.",
        "PENALTY on DAL-DAL Delay of Game 5 yards accepted.": "PENALTY on DAL, Delay of Game, 5 yards, enforced.",
        "PENALTY on KC-J.Smith Personal Foul / Defense 15 yards accepted.": "PENALTY on KC-J.Smith, Personal Foul, 15 "
        "yards, enforced.",
        # 2018-19: "Penalty on" with a space before the name, a "Tr." initial and a sentence-case foul
        "Penalty on JAX J.O'Shaughnessy False start 5 yards enforced at JAX 29. No Play.": "PENALTY on "
        "JAX-J.O'Shaughnessy, False Start, 5 yards, enforced at JAX 29. No Play.",
        "Penalty on NE E.Roberts Illegal block in the back 9 yards enforced at NE 19.": "PENALTY on NE-E.Roberts, "
        "Illegal Block Above the Waist, 9 yards, enforced at NE 19.",
        # 2021: a spaced two-letter initial in the dashed form
        "PENALTY on NE-Ca. Davis - Encroachment - 5 yards - enforced at NE 30.": "PENALTY on NE-Ca. Davis, "
        "Encroachment, 5 yards, enforced at NE 30.",
        "PENALTY on KC-Tr. Smith Offensive Holding 10 yards enforced at KC 20.": "PENALTY on KC-Tr. Smith, Offensive "
        "Holding, 10 yards, enforced at KC 20.",
        "Penalty on DET-L.Toilolo Illegal Formation declined.": "Penalty on DET-L.Toilolo Illegal Formation declined.",
        "Team penalty on NYJ Delay of game 5 yards enforced at NYJ 29. No Play.": "PENALTY on NYJ, Delay of Game, 5 "
        "yards, enforced at NYJ 29. No Play.",
        "Penalty on ARI A.Name Facemasking 15 yards enforced at ARI 20.": "PENALTY on ARI-A.Name, Face Mask, 15 yards, "
        "enforced at ARI 20.",
        "Team penalty on DEN 12 men in the huddle 5 yards enforced at DEN 29.": "PENALTY on DEN, 12 Men in the Huddle, "
        "5 yards, enforced at DEN 29.",
        # a declined foul has no type on ESPN either: left as it is
        "PENALTY on DAL-L.Vander Esch Defensive Holding 5 yards declined.": "PENALTY on DAL-L.Vander Esch Defensive "
        "Holding 5 yards declined.",
    }
    assert {raw: _gsis_penalty_commas(raw) for raw in rewrites} == rewrites
    # a type already in nflverse's title case is never re-cased or renamed
    from sportsdataverse.nfl.cbs_pbp.to_espn_summary import _foul_title

    assert [_foul_title(t) for t in ("Offensive 12 On-field", "Horse Collar")] == [
        "Offensive 12 On-field",
        "Horse Collar Tackle",
    ]
    # "LARC", the Chargers' 2020-22 GSIS code, becomes ESPN's LAC before the foul rules read the team
    from sportsdataverse.football.cbs_common import _norm_text
    from sportsdataverse.nfl.cbs_pbp.to_espn_summary import _TEXT_ABBR_FIXES

    larc = _norm_text("PENALTY on LARC-J.Smith False Start 5 yards enforced at LARC 30.", _TEXT_ABBR_FIXES)
    assert _gsis_penalty_commas(larc) == "PENALTY on LAC-J.Smith, False Start, 5 yards, enforced at LAC 30."


def _row(summary, play_id):
    """The emitted row of one CBS play id."""
    return next(p for d in summary["drives"]["previous"] for p in d["plays"] if p["id"].endswith(str(play_id)))


def test_play_ids_too_long_for_a_gsis_id_are_numbered_in_order():
    """Weeks 1 to 5 of 2021 carry 13-digit ids (401326127's first is 1631838182155), too long for the processor."""
    plays, drives, scoreboard = _bodies(_load())
    ordered = sorted(plays, key=lambda p: int(p["id"]))
    long = [{**p, "id": str(1631838182155 + 7 * i)} for i, p in enumerate(ordered)]
    summary, notes = _cbs_nfl_to_espn_summary(long, drives, scoreboard, CLE_JAX_ROW)
    usual, usual_notes = _cbs_nfl_to_espn_summary(ordered, drives, scoreboard, CLE_JAX_ROW)
    rows, kept = ([p for d in s["drives"]["previous"] for p in d["plays"]] for s in (summary, usual))
    assert max(len(p["id"]) for p in rows) <= 18
    # ESPN's own 401326127280 is another play, so no made-up id may look like a real one (at most 4 digits)
    assert min(int(p["id"].removeprefix(CLE_JAX_ROW["espn_event_id"])) for p in rows) >= 100_000
    assert [p["text"] for p in rows] == [p["text"] for p in kept]
    assert any("numbered in order" in n for n in notes) and not any("numbered in order" in n for n in usual_notes)


@pytest.mark.parametrize(
    ("text", "made"),
    [
        # 401671789's fourth quarter: CBS files the failed try as a completed pass for 2 yards
        ("TWO-POINT CONVERSION ATTEMPT. C.Williams pass to D.Moore is incomplete. ATTEMPT FAILS.", 0),
        ("TWO-POINT CONVERSION ATTEMPT. C.Williams pass to D.Moore is complete. ATTEMPT SUCCEEDS.", 2),
        # a try that a penalty wiped out leaves only its replay on the touchdown
        (
            "TWO-POINT CONVERSION ATTEMPT. G.Smith pass to D.Metcalf is complete. ATTEMPT SUCCEEDS. PENALTY on "
            "SEA-D.Metcalf - Offensive Pass Interference - 10 yards - enforced at DET 2 - No Play.",
            None,
        ),
    ],
)
def test_a_two_point_try_rides_on_its_touchdown_and_is_no_play_of_its_own(text, made):
    plays, drives, scoreboard = _bodies(_load())
    ordered = sorted(plays, key=lambda p: int(p["id"]))
    at = next(
        i for i, p in enumerate(ordered) if (p["subplays"]["subplay"] or [{}])[0].get("type") == "PointAfterTouchdown"
    )
    caught = {"yards_to_endzone": "2", "yards_on_play": "2", "team_in_possession": ordered[at]["team_in_possession"]}
    tried = {
        **ordered[at],
        "description": text,
        "score_on_play": "No",
        "score_type": None,
        "subplays": {"subplay": [{"type": "CompletePass", "order": "1", "complete_pass": caught}]},
    }
    rows_in = [*ordered[:at], tried, *ordered[at + 1 :]]
    if made is None:
        replay = "TWO-POINT CONVERSION ATTEMPT. G.Smith pass to J.Fant is incomplete. ATTEMPT FAILS."
        rows_in.insert(at + 1, {**tried, "id": str(int(tried["id"]) + 1), "description": replay})
    summary, _ = _cbs_nfl_to_espn_summary(rows_in, drives, scoreboard, CLE_JAX_ROW)
    rows = [p for d in summary["drives"]["previous"] for p in d["plays"]]
    assert not any(p["text"].startswith("TWO-POINT") for p in rows)
    if made is None:
        assert not any("ATTEMPT SUCCEEDS" in p["text"] for p in rows)
        text, made = replay, 0
    touchdown = next(i for i, p in enumerate(rows) if text[:75] in p["text"])
    assert rows[touchdown]["type"]["abbreviation"] == "TD"
    before = rows[touchdown - 1]["homeScore"] + rows[touchdown - 1]["awayScore"]
    assert rows[touchdown]["homeScore"] + rows[touchdown]["awayScore"] == before + 6 + made


@pytest.mark.parametrize("drive", ["99", "0"], ids=["its own drive", "no drive"])
@pytest.mark.parametrize("season", [2020, 2026])
def test_a_drive_that_is_only_an_interception_belongs_to_the_passer(drive, season):
    """Row and subplay both name the catcher's club through 2021 and the passer's in 2026, and no other play
    outvotes the row (401127863, 2019)."""
    plays, _, scoreboard = _bodies(_load())
    ordered = sorted(plays, key=lambda p: int(p["id"]))
    clubs = sorted({str(p["team_in_possession"]) for p in ordered if p.get("team_in_possession")})
    snap = next(p for p in ordered if (p["subplays"]["subplay"] or [{}])[0].get("type") == "IncompletePass")
    passer = str(snap["team_in_possession"])
    other = next(c for c in clubs if c != passer)
    named = other if season == 2020 else passer
    row = {**CLE_JAX_ROW, "season": season}
    picked = json.loads(json.dumps(snap))
    picked.update(
        description="J.Flacco pass deep right INTERCEPTED by J.Bates at BLT 37. J.Bates to BLT 16 for 21 yards.",
        drive_id=drive,
        team_in_possession=named,
    )
    picked["subplays"]["subplay"] = [
        {"type": "IncompletePass", "order": "1", "incomplete_pass": {"yards_to_endzone": "60", "yards_on_play": "0"}},
        {
            "type": "InterceptionReturn",
            "order": "2",
            "interception_return": {"yards_to_endzone": "37", "yards_on_play": "21", "team_in_possession": named},
        },
    ]
    kept, _ = _cbs_nfl_to_espn_summary(ordered, None, scoreboard, row)
    summary, _ = _cbs_nfl_to_espn_summary([picked if p is snap else p for p in ordered], None, scoreboard, row)
    assert _row(summary, snap["id"])["start"]["team"] == _row(kept, snap["id"])["start"]["team"]
    end = _row(summary, snap["id"])["end"]["team"]
    assert end != _row(kept, snap["id"])["start"]["team"]


def test_a_snap_filed_in_the_drive_before_it_keeps_its_own_offense():
    plays, _, scoreboard = _bodies(_load())
    ordered = sorted(plays, key=lambda p: int(p["id"]))
    kept, _ = _cbs_nfl_to_espn_summary(ordered, None, scoreboard, CLE_JAX_ROW)
    at = next(
        i
        for i, p in enumerate(ordered)
        if i > 20
        and [s["type"] for s in p["subplays"]["subplay"]] == ["Rush"]
        and p["down"] == "1"
        and "PENALTY" not in p["description"]
        and "FUMBLES" not in p["description"]
    )
    before = next(p for p in reversed(ordered[:at]) if p["drive_id"] != ordered[at]["drive_id"])
    moved = [{**p, "drive_id": before["drive_id"]} if i == at else p for i, p in enumerate(ordered)]
    summary, _ = _cbs_nfl_to_espn_summary(moved, None, scoreboard, CLE_JAX_ROW)
    assert _row(summary, ordered[at]["id"])["start"] == _row(kept, ordered[at]["id"])["start"]


def test_rows_with_no_drive_are_not_one_drive_between_them():
    """CBS numbers a row with no drive 0: pooled, 401030714's kicks all went to whichever club had more of them."""
    from sportsdataverse.nfl.cbs_pbp.to_espn_summary import _drive_teams

    def snap(drive, team):
        return {"drive_id": drive, "team_in_possession": team, "subplays": {"subplay": [{"type": "Rush"}]}}

    assert _drive_teams([snap("0", "1"), snap("0", "1"), snap("0", "2"), snap("4", "2")], None) == {"4": "2"}


def test_a_row_with_no_club_is_not_the_other_club():
    """401128091 (2019): club "0" on one row, and Dallas's drive of one interception went to club 0."""
    from sportsdataverse.nfl.cbs_pbp.to_espn_summary import _drive_teams

    def row(drive, team, kind, body):
        return {
            "drive_id": drive,
            "team_in_possession": team,
            "subplays": {"subplay": [{"type": kind, "interception_return": body}]},
        }

    pick = row("1", "422", "InterceptionReturn", {"team_in_possession": "422"})
    rows = [pick, row("2", "422", "Rush", {}), row("3", "411", "Rush", {}), row("3", "0", "Rush", {})]
    assert _drive_teams(rows, None, 2019) == {"1": "411", "2": "422", "3": "411"}


def test_a_kickoff_with_no_drive_goes_to_the_club_that_kicked():
    """401030714: "S.Gostkowski kicks 66 yards from NE 35" was filed under Houston, with drive 0."""
    plays, _, scoreboard = _bodies(_load())
    ordered = sorted(plays, key=lambda p: int(p["id"]))
    kept, _ = _cbs_nfl_to_espn_summary(ordered, None, scoreboard, CLE_JAX_ROW)
    clubs = sorted({str(p["team_in_possession"]) for p in ordered if p.get("team_in_possession")})
    kicks = [p["id"] for p in ordered if (p["subplays"]["subplay"] or [{}])[0].get("type") == "Kickoff"]
    assert kicks
    for club in clubs:
        loose = [{**p, "drive_id": "0", "team_in_possession": club} if p["id"] in kicks else p for p in ordered]
        summary, _ = _cbs_nfl_to_espn_summary(loose, None, scoreboard, CLE_JAX_ROW)
        for kick in kicks:
            assert _row(summary, kick)["start"]["team"] == _row(kept, kick)["start"]["team"]


def test_the_kicks_settle_a_short_drive():
    """401547427 (2023): a kickoff and an interception, and the row names the club that caught the ball."""
    from sportsdataverse.nfl.cbs_pbp.to_espn_summary import _drive_teams

    def row(drive, team, kind):
        return {"drive_id": drive, "team_in_possession": team, "subplays": {"subplay": [{"type": kind}]}}

    rows = [row("8", "415", "Kickoff"), row("8", "415", "InterceptionReturn"), row("9", "406", "Rush")]
    assert _drive_teams(rows, None, 2023, lambda play: str(play["team_in_possession"]))["8"] == "406"
    # a kickoff that names neither club, such as an onside kick, has no vote
    assert _drive_teams(rows, None, 2023)["8"] == "415"
    # a punt's row names the club that punted
    assert _drive_teams([row("3", "406", "Punt"), row("4", "415", "Rush")], None, 2023)["3"] == "406"


def test_a_flag_with_no_drive_stays_with_the_club_that_had_the_ball():
    """401220270 (2020): "PENALTY on HOU-B.Dunn, Neutral Zone Infraction" names Houston, which was on defense."""
    plays, _, scoreboard = _bodies(_load())
    ordered = sorted(plays, key=lambda p: int(p["id"]))
    clubs = sorted({str(p["team_in_possession"]) for p in ordered if p.get("team_in_possession")})
    kinds = [[s.get("type") for s in p["subplays"]["subplay"] or []] for p in ordered]
    at = next(i for i in range(1, len(ordered)) if kinds[i - 1] == ["Rush"] and kinds[i] == ["Rush"])
    offense = str(ordered[at]["team_in_possession"])
    flag = {
        **ordered[at],
        "description": "PENALTY on JAX-B.Dunn, Neutral Zone Infraction, 5 yards, enforced at JAX 40. No Play.",
        "drive_id": "0",
        "team_in_possession": next(c for c in clubs if c != offense),
        "subplays": {"subplay": [{"type": "Penalty", "order": "1", "penalty": {"yards_to_endzone": "40"}}]},
    }
    summary, _ = _cbs_nfl_to_espn_summary([*ordered[:at], flag, *ordered[at + 1 :]], None, scoreboard, CLE_JAX_ROW)
    before = _row(summary, ordered[at - 1]["id"])
    assert _row(summary, flag["id"])["start"]["team"] == before["start"]["team"]


def test_an_interception_after_a_misfiled_snap_belongs_to_the_passer():
    """401220190 (2020): P.Rivers' last two throws were filed in the Bengals' drive, the second one picked off."""
    from sportsdataverse.nfl.cbs_pbp.to_espn_summary import _drive_teams

    plays, _, scoreboard = _bodies(_load())
    ordered = sorted(plays, key=lambda p: int(p["id"]))
    clubs = sorted({str(p["team_in_possession"]) for p in ordered if p.get("team_in_possession")})
    kinds = [[s.get("type") for s in p["subplays"]["subplay"] or []] for p in ordered]
    at = next(
        i
        for i in range(3, len(ordered))
        if kinds[i] in (["Rush"], ["IncompletePass"], ["CompletePass"])
        and str(ordered[i].get("down")) == "2"
        and ordered[i - 1]["drive_id"] == ordered[i]["drive_id"]
        and str(ordered[i - 1].get("down")) == "1"
        and len(kinds[i - 1]) == 1
    )
    passer = str(ordered[at]["team_in_possession"])
    other = next(c for c in clubs if c != passer)
    owners = _drive_teams(ordered, None, 2020)
    drive = max((d for d in owners if owners[d] == other), key=lambda d: sum(p["drive_id"] == d for p in ordered))
    first = {**ordered[at - 1], "drive_id": drive}
    picked = {
        **ordered[at],
        "description": "P.Rivers pass deep left INTERCEPTED by J.Bates at CIN 12. J.Bates to CIN 12 for no gain.",
        "drive_id": drive,
        "team_in_possession": other,
        "subplays": {
            "subplay": [
                {"type": "Interception", "order": "1", "interception": {"yards_to_endzone": "60"}},
                {"type": "InterceptionReturn", "order": "2", "interception_return": {"team_in_possession": other}},
            ]
        },
    }
    row = {**CLE_JAX_ROW, "season": 2020}
    summary, _ = _cbs_nfl_to_espn_summary(
        [*ordered[: at - 1], first, picked, *ordered[at + 1 :]], None, scoreboard, row
    )
    assert _row(summary, first["id"])["start"]["team"] == _row(summary, picked["id"])["start"]["team"]
    kept, _ = _cbs_nfl_to_espn_summary(ordered, None, scoreboard, row)
    assert _row(summary, picked["id"])["start"]["team"] == _row(kept, ordered[at]["id"])["start"]["team"]


#: Browns and Jaguars: ESPN's team ids by their code.
_ESPN_ID = {"CLE": "5", "JAX": "30"}


def _starts(*rows, drives=None):
    """The ``start`` of each row of a made-up CBS game: (club, drive, down, subplay, yards to go, gained, text)."""
    from sportsdataverse.nfl.cbs_pbp.to_espn_summary import CBS_TEAMS

    cbs_id = {code: next(k for k, v in CBS_TEAMS.items() if v[0] == espn) for code, espn in _ESPN_ID.items()}
    plays, _, scoreboard = _bodies(_load())
    made = []
    for number, (club, drive, down, kind, to_go, gained, text) in enumerate(rows, 1):
        body = {"team_in_possession": cbs_id[club], "yards_on_play": str(gained)}
        body |= {} if to_go is None else {"yards_to_endzone": str(to_go)}
        made.append(
            {
                **plays[0],
                "id": str(20 * number),
                "drive_id": drive,
                "team_in_possession": cbs_id[club],
                "down": down,
                "distance": "10",
                "score_on_play": "No",
                "description": text,
                "subplays": {"subplay": [{"type": kind, "order": "1", _BODY[kind]: body}]},
            }
        )
    summary, _ = _cbs_nfl_to_espn_summary(made, drives, scoreboard, {**CLE_JAX_ROW, "season": 2020})
    code = {v: k for k, v in _ESPN_ID.items()}
    found = [_row(summary, play["id"])["start"] for play in made]
    return [(code[str(start["team"]["id"])], start["yardsToEndzone"]) for start in found]


_BODY = {
    "Kickoff": "kickoff",
    "Penalty": "penalty",
    "Rush": "rush",
    "Punt": "punt",
    "IncompletePass": "incomplete_pass",
    "MissedFieldGoal": "missed_fieldgoal",
    "InterceptionReturn": "interception_return",
}
_FLAG = "PENALTY on JAX-B.Dunn, Neutral Zone Infraction, 5 yards, enforced at CLE 40."


@pytest.mark.parametrize(
    ("before", "club"),
    [
        (("CLE", "5", "1", "Rush", 65, 5, "N.Chubb left end to CLE 40 for 5 yards."), "CLE"),
        # the other club has the ball next, so the row's own club stands (401437634, 401547476)
        (("CLE", "5", "4", "IncompletePass", 60, 0, "B.Mayfield pass incomplete short left."), "JAX"),
        (("CLE", "5", "2", "MissedFieldGoal", 30, 0, "C.Parkey 48 yard field goal is No Good."), "JAX"),
        (("CLE", "5", "4", "Punt", 60, 40, "J.Gillan punts 40 yards to JAX 20."), "JAX"),
    ],
)
def test_a_flag_with_no_drive_goes_by_the_row_after_the_ball_is_given_up(before, club):
    assert _starts(before, ("JAX", "0", "1", "Penalty", 60, 0, _FLAG))[1][0] == club


def test_an_interception_with_no_drive_starts_where_the_last_play_ended():
    """401220150 (2020): the row gives the spot from the other end, and no drive says which end is right."""
    run = ("CLE", "5", "1", "Rush", 65, 5, "N.Chubb left end to CLE 40 for 5 yards.")
    pick = ("JAX", "0", "2", "InterceptionReturn", 40, 0, "B.Mayfield pass INTERCEPTED by J.Allen at JAX 40.")
    assert _starts(run, pick)[1] == ("CLE", 60)
    # nothing is known after a kickoff, even with a row in between that gives no spot
    kick = ("CLE", "0", "0", "Kickoff", 65, 0, "C.Parkey kicks 65 yards from CLE 35 to end zone, Touchback.")
    blank = ("JAX", "0", "0", "Penalty", None, 0, "Timeout.")
    pick = ("JAX", "0", "1", "InterceptionReturn", 30, 0, "B.Mayfield pass INTERCEPTED by J.Allen at JAX 30.")
    assert _starts(kick, blank, pick)[2] == ("CLE", 30)


@pytest.mark.parametrize("kind", ["Kickoff", "Penalty"])
@pytest.mark.parametrize("filed", ["CLE", "JAX"])
def test_a_kickoff_goes_to_the_club_its_text_names(kind, filed):
    """A flag that wipes a kickoff out leaves CBS's row a penalty alone (401437762, 2022)."""
    kick = "C.Parkey kicks 65 yards from CLE 35 to end zone, Touchback."
    row = (filed, "5", "0", kind, 35, 0, kick + (" PENALTY on CLE, Offside. No Play." if kind == "Penalty" else ""))
    run = ("JAX", "5", "1", "Rush", 75, 5, "J.Robinson left end to JAX 30 for 5 yards.")
    assert _starts(row, run, run)[0] == ("CLE", 65)


@pytest.mark.parametrize(
    ("kick", "club"),
    [
        ("C.Parkey kicks 65 yards from CLE 35 to end zone, Touchback.", "JAX"),
        ("C.Parkey kicks onside 12 yards from CLE 35 to CLE 47.", "CLE"),
        (
            "C.Parkey kicks 60 yards from CLE 35 to JAX 5. J.Agnew MUFFS catch, RECOVERED by CLE-J.Peoples at JAX 9.",
            "CLE",
        ),
    ],
)
def test_a_kickoffs_vote_for_a_short_drive(kick, club):
    """The receiver's drive, unless the kicking club kept the ball."""
    other = ("JAX", "6", "1", "Rush", 75, 5, "J.Robinson left end to JAX 30 for 5 yards.")
    snap = ("CLE", "5", "4", "IncompletePass", 9, 0, "B.Mayfield pass incomplete short left.")
    assert _starts(("CLE", "5", "0", "Kickoff", 65, 0, kick), snap, other)[1][0] == club


def test_a_misfiled_series_measures_its_spots_from_its_own_end():
    """The Jaguars own the drive; the Browns' last two snaps were filed in it."""
    owner = ("JAX", "5", "1", "Rush", 60, 5, "J.Robinson left end to JAX 45 for 5 yards.")
    run = ("CLE", "5", "1", "Rush", 80, 5, "N.Chubb left end to CLE 25 for 5 yards.")
    pick = ("JAX", "5", "2", "InterceptionReturn", 75, 0, "B.Mayfield pass INTERCEPTED by J.Allen at CLE 40.")
    assert _starts(owner, owner, owner, run, pick)[3:] == [("CLE", 80), ("CLE", 75)]


def test_a_flagged_kickoff_says_nothing_about_where_the_drive_starts():
    """CBS files a kickoff that a flag wiped out as the penalty alone; the drive's first snap is intercepted."""
    text = (
        "C.York kicks 65 yards from CLE 35 to end zone - Touchback. PENALTY on CLE-H.Miller, Illegal Formation, "
        "5 yards, enforced at CLE 35 - No Play."
    )
    flagged = ("CLE", "5", "0", "Penalty", 65, 0, text)
    kick = ("CLE", "5", "0", "Kickoff", 70, 0, "C.York kicks 70 yards from CLE 30 to end zone, Touchback.")
    # before 2022 an interception names the club that caught it
    pick = ("CLE", "5", "1", "InterceptionReturn", 75, 0, "T.Lawrence pass INTERCEPTED by D.Ward at JAX 40.")
    assert _starts(flagged, kick, pick)[2] == _starts(kick, pick)[1] == ("JAX", 75)
    # with the drives on file the owner is stated, and only the spot the flagged kick left could mislead
    drives = [{"id": "5", "team_id": "416", "starting_yardline": "JAC 25"}]
    assert _starts(flagged, kick, pick, drives=drives)[2] == ("JAX", 75)


def test_an_overturned_two_point_try_keeps_only_its_last_ruling():
    """401326383, third quarter: the replay took the two points back, and the processor reads the folded text."""
    good = "TWO-POINT CONVERSION ATTEMPT. D.Prescott pass to D.Schultz is complete. ATTEMPT SUCCEEDS."
    review = "The Replay Official reviewed the runner broke the plane and the play was overturned."
    failed = "TWO-POINT CONVERSION ATTEMPT. D.Prescott pass incomplete. ATTEMPT FAILS."
    for text, made in ((good, 2), (f"{good} {review} {failed}", 0), (f"{failed} {review} {good}", 2)):
        plays, drives, scoreboard = _bodies(_load())
        ordered = sorted(plays, key=lambda p: int(p["id"]))
        types = [(p["subplays"]["subplay"] or [{}])[0].get("type") for p in ordered]
        at = types.index("PointAfterTouchdown")
        tried = {**ordered[at], "description": text, "subplays": {"subplay": [{"type": "CompletePass", "order": "1"}]}}
        summary, _ = _cbs_nfl_to_espn_summary([*ordered[:at], tried], drives, scoreboard, CLE_JAX_ROW)
        rows = [p for d in summary["drives"]["previous"] for p in d["plays"]]
        touchdown = next(i for i, p in enumerate(rows) if "ATTEMPT" in p["text"])
        assert rows[touchdown]["pointAfterAttempt"]["value"] == made
        assert ("ATTEMPT SUCCEEDS" in rows[touchdown]["text"], "ATTEMPT FAILS" in rows[touchdown]["text"]) == (
            made == 2,
            made == 0,
        )


def test_an_overturned_kicked_try_keeps_only_its_last_ruling():
    good, missed = "J.Tucker extra point is GOOD, Center-M.Cox.", "J.Tucker extra point is No Good, Wide Right."
    review = "The Replay Official reviewed the kick ruling and the play was overturned."
    for text, made in ((f"{good} {review} {missed}", 0), (f"{missed} {review} {good}", 1)):
        plays, drives, scoreboard = _bodies(_load())
        ordered = sorted(plays, key=lambda p: int(p["id"]))
        types = [(p["subplays"]["subplay"] or [{}])[0].get("type") for p in ordered]
        at = types.index("PointAfterTouchdown")
        summary, _ = _cbs_nfl_to_espn_summary(
            [*ordered[:at], {**ordered[at], "description": text}], drives, scoreboard, CLE_JAX_ROW
        )
        touchdown = next(p for d in summary["drives"]["previous"] for p in d["plays"] if "J.Tucker" in p["text"])
        assert touchdown["pointAfterAttempt"]["value"] == made
        assert ("is GOOD" in touchdown["text"]) == (made == 1)


@pytest.mark.parametrize(
    ("listed", "text", "yards"),
    [
        # 401326464, play 3117: CBS lists only the fumble that ended the return
        (
            [("FumbleReturn", "0")],
            "C.Boswell kicks 63 yards from PIT 35 to CHI 2. J.Grant to CHI 34 for 32 yards (J.Pierre). "
            "FUMBLES (J.Pierre) - RECOVERED by PIT-C.Boswell at CHI 42.",
            32,
        ),
        # 401772882, play 2260: the returner muffs the catch, picks it up and runs
        (
            [("Kickoff", "50"), ("FumbleReturn", "0")],
            "R.Fitzgerald kicks 50 yards from CAR 35 to ATL 15. N.Brooks MUFFS catch and recovers at ATL 16. "
            "N.Brooks to ATL 27 for 11 yards (B.Martin-Scott). FUMBLES (B.Martin-Scott) RECOVERED by CAR-P.Umanmielen.",
            11,
        ),
        # the same with "touched at" as 401127897 writes it, and a flag beside a lone fumble
        (
            [("FumbleReturn", "0"), ("Penalty", "5")],
            "J.Elliott kicks 50 yards from CAR 35 to PHI 15. B.Scott MUFFS catch touched at PHI 7 and recovers at PHI 11. "
            "B.Scott to PHI 22 for 11 yards (A.Smith). FUMBLES (A.Smith), recovered by PHI-B.Scott at PHI 22. "
            "PENALTY on CAR-A.Smith, Offside, 5 yards, declined.",
            11,
        ),
        # 401772773, play 3838: a teammate picks up the muff, and his run is the return
        (
            [("Kickoff", "66"), ("FumbleReturn", "15")],
            "J.Myers kicks 66 yards from SEA 35 to ARI -1. E.Demercado MUFFS catch recovered by ARI-G.Dortch at ARI 1. "
            "G.Dortch to ARI 16 for 15 yards (B.Russell; P.O'Connell).",
            15,
        ),
    ],
)
def test_a_fumbled_kickoff_has_its_return_yards(listed, text, yards):
    plays, drives, scoreboard = _bodies(_load())
    kick = next(p for p in plays if (p["subplays"]["subplay"] or [{}])[0].get("type") == "Kickoff")
    body = {"Kickoff": "kickoff", "FumbleReturn": "fumble_return", "Penalty": "penalty"}
    kick["subplays"] = {
        "subplay": [{"type": t, "order": str(i), body[t]: {"yards_on_play": y}} for i, (t, y) in enumerate(listed)]
    }
    kick["description"] = text
    summary, _ = _cbs_nfl_to_espn_summary(plays, drives, scoreboard, CLE_JAX_ROW)
    row = _row(summary, kick["id"])
    assert (row["type"]["text"], row["statYardage"]) == ("Kickoff", yards)


@pytest.mark.parametrize("first", ["FumbleReturn", "Penalty", None])
def test_a_kickoff_is_a_kickoff_whatever_cbs_lists_first(first):
    """401438003's Cowboys kickoff lists the Buccaneers' fumble before the kick."""
    plays, drives, scoreboard = _bodies(_load())
    ordered = sorted(plays, key=lambda p: int(p["id"]))
    kick = next(p for p in ordered if (p["subplays"]["subplay"] or [{}])[0].get("type") == "Kickoff")
    usual, _ = _cbs_nfl_to_espn_summary(ordered, drives, scoreboard, CLE_JAX_ROW)
    if first:
        kick["subplays"] = {"subplay": [{"type": first, "order": "0"}, *kick["subplays"]["subplay"]]}
    summary, _ = _cbs_nfl_to_espn_summary(ordered, drives, scoreboard, CLE_JAX_ROW)
    row, same = _row(summary, kick["id"]), _row(usual, kick["id"])
    assert [row["type"]["text"], row["start"], row["statYardage"]] == [
        same["type"]["text"],
        same["start"],
        same["statYardage"],
    ]


def test_a_flag_listed_before_a_kick_return_leaves_the_return_yards():
    """CBS files A.Dulin's 27-yard return, with a Titans flag, as penalty, kickoff and return."""
    from sportsdataverse.nfl.cbs_pbp.to_espn_summary import _stat_yardage, _subplays

    listed = [("Penalty", "penalty", 5), ("Kickoff", "kickoff", 65), ("KickReturn", "kick_return", 27)]
    row = {"subplays": {"subplay": [{"type": kind, body: {"yards_on_play": str(n)}} for kind, body, n in listed]}}
    subplays = _subplays(row)
    assert _stat_yardage([s["type"] for s in subplays], subplays, "406") == 27


def test_a_ruling_restated_without_the_try_is_still_a_two_point_try():
    from sportsdataverse.nfl.cbs_pbp.to_espn_summary import _OVERTURNED_TRY_RE, _point_after

    text = "TWO-POINT CONVERSION ATTEMPT. A.Bell rushes left end. ATTEMPT FAILS. The play was overturned. ATTEMPT SUCCEEDS."
    points, after = _point_after({}, _OVERTURNED_TRY_RE.split(text)[-1])
    assert (points, after["text"]) == (2, "Two Point Conversion Good")


def test_a_fumbled_kickoff_run_in_by_the_kicking_club_scores_for_it():
    """401547621, third quarter: CBS names Denver, who fumbled, on New England's recovery and touchdown."""
    plays, drives, scoreboard = _bodies(_load())
    ordered = sorted(plays, key=lambda p: int(p["id"]))
    at = next(i for i, p in enumerate(ordered) if (p["subplays"]["subplay"] or [{}])[0].get("type") == "Kickoff")
    fumble = {"team_in_possession": "416", "yards_to_endzone": "65", "yards_on_play": "1"}
    kick = {"team_in_possession": "434", "yards_to_endzone": "65", "yards_on_play": "66"}
    subplays = [{"type": "FumbleReturn", "fumble_return": fumble}, {"type": "Kickoff", "kickoff": kick}]
    text = (
        "C.Ryland kicks 66 yards from CLE 35 to JAX -1. M.Mims to JAX 9 for 10 yards (M.Mapu). FUMBLES (M.Mapu) - "
        "RECOVERED by CLE-C.Davis at JAX 1. C.Davis for 1 yard - TOUCHDOWN."
    )
    scored = {"score_on_play": "Yes", "short_score": "TD - C. Davis", "team_in_possession": "416"}
    ordered[at] = {**ordered[at], **scored, "description": text, "subplays": {"subplay": subplays}}
    summary, _ = _cbs_nfl_to_espn_summary(ordered[: at + 1], drives, scoreboard, CLE_JAX_ROW)
    row = _row(summary, ordered[at]["id"])
    assert (row["type"]["text"], row["start"]["team"]["id"]) == ("Kickoff Return Touchdown", "5")
    home_is_cle = scoreboard["hometeam"]["id"] == "434"
    assert (row["homeScore"], row["awayScore"]) == ((6, 0) if home_is_cle else (0, 6))


def test_a_period_end_and_a_timeout_in_one_gap_get_their_own_ids(cle_jax_summary):
    """401326128 filed both under one id, and the processor dropped one; a touchdown's next id is its try's."""
    from sportsdataverse.nfl.cbs_pbp.to_espn_summary import _synthesize_admin_rows

    summary, _ = cle_jax_summary
    event = CLE_JAX_ROW["espn_event_id"]
    stoppages = ("Timeout", "End Period", "End of Half", "End of Regulation", "End of Game")
    rows = [p for d in summary["drives"]["previous"] for p in d["plays"] if p["type"]["text"] not in stoppages]
    second = next(i for i, p in enumerate(rows) if p["period"]["number"] == 2)
    scored = next(i for i, p in enumerate(rows) if p["type"]["abbreviation"] == "TD")
    rows[scored]["type"] = {**rows[scored]["type"], "abbreviation": "SFOP"}  # as a strip sack's touchdown has
    drops = sorted((second, scored + 1))
    left = [(3 - sum(i >= at for at in drops), 3) for i in range(len(rows))]
    made = _synthesize_admin_rows(rows, left, "30", "5", {"30": "JAX", "5": "CLE"}, event, [])
    ids = [int(p["id"]) for p in made]
    assert ids == sorted(set(ids))
    assert sum(p["type"]["text"] == "Timeout" for p in made) == 2
    assert int(rows[scored]["id"]) + 1 not in ids


@pytest.mark.parametrize("types", [["Kickoff"], ["Kickoff", "KickReturn"], ["Penalty"], ["FumbleReturn", "Kickoff"]])
def test_every_kickoff_row_gives_its_drive_to_the_receiving_club(types):
    from sportsdataverse.nfl.cbs_pbp.to_espn_summary import _drive_teams

    kick = {
        "drive_id": "5",
        "team_in_possession": "406",
        "description": "C.York kicks 65 yards from CLE 35.",
        "subplays": {"subplay": [{"type": kind} for kind in types]},
    }
    other = {**kick, "drive_id": "0", "team_in_possession": "415"}
    assert _drive_teams([kick, other], None, 2020, lambda play: "406") == {"5": "415"}


def _rows(summary):
    return [p for d in summary["drives"]["previous"] for p in d["plays"]]


def test_a_game_that_states_where_plays_ended_starts_them_a_gain_back():
    """Four sampled games of 2018 do ("M.Ryan pass short left to M.Sanu to PHI 10 for 10 yards" at the 10, 401030710),
    and the 10-yard catch read as a touchdown."""
    plays, drives, scoreboard = _bodies(_load())
    ended, plain = [], set()
    for play in sorted(plays, key=lambda p: int(p["id"])):
        listed = (play.get("subplays") or {}).get("subplay") or []
        if len(listed) == 1 and listed[0]["type"] in ("Rush", "CompletePass", "IncompletePass"):
            name = next(k for k, v in listed[0].items() if isinstance(v, dict))
            body = listed[0][name]
            left = int(body["yards_to_endzone"]) - int(body.get("yards_on_play") or 0)
            play = {**play, "subplays": {"subplay": [{**listed[0], name: {**body, "yards_to_endzone": str(left)}}]}}
            plain.add(CLE_JAX_ROW["espn_event_id"] + str(play["id"]))
        ended.append(play)
    usual, usual_notes = _cbs_nfl_to_espn_summary(plays, drives, scoreboard, CLE_JAX_ROW)
    summary, notes = _cbs_nfl_to_espn_summary(ended, drives, scoreboard, CLE_JAX_ROW)
    starts = [
        {p["id"]: p["start"]["yardsToEndzone"] for p in _rows(s) if p["id"] in plain and "sacked" not in p["text"]}
        for s in (usual, summary)
    ]
    assert len(starts[0]) > 60
    assert starts[0] == starts[1]
    assert any("where each play ended" in n for n in notes) and not any(
        "where each play ended" in n for n in usual_notes
    )


def test_plays_that_count_1_2_3_are_numbered_apart():
    """Eight sampled games of 2018-19 do, which left no number free for a touchdown's try or a timeout."""
    plays, drives, scoreboard = _bodies(_load())
    counted = [{**p, "id": str(i)} for i, p in enumerate(sorted(plays, key=lambda p: int(p["id"])), 1)]
    summary, notes = _cbs_nfl_to_espn_summary(counted, drives, scoreboard, CLE_JAX_ROW)
    ids = {int(p["id"]) for p in _rows(summary)}
    assert any("count 1, 2, 3" in n for n in notes)
    assert (
        not {int(p["id"]) + 1 for p in _rows(summary) if (p.get("scoringType") or {}).get("abbreviation") == "TD"} & ids
    )


@pytest.mark.parametrize(
    ("kind", "text", "made"),
    [
        ("IncompletePass", "11-C.Wentz incomplete. Intended for 17-A.Jeffery.", 0),  # 401127863
        ("CompletePass", "M.Schaub complete to C.Ridley. C.Ridley to SEA End Zone for 2 yards. Conversion is good.", 2),
    ],
)
def test_a_try_cbs_does_not_name_is_folded_into_its_touchdown(kind, text, made):
    plays, drives, scoreboard = _bodies(_load())
    ordered = sorted(plays, key=lambda p: int(p["id"]))
    usual, _ = _cbs_nfl_to_espn_summary(ordered, drives, scoreboard, CLE_JAX_ROW)
    at = next(i for i, p in enumerate(ordered) if p["subplays"]["subplay"][0]["type"] == "PointAfterTouchdown")
    kick = ordered[at]
    bare = {
        **kick,
        "description": text,
        "down": "0",
        "distance": "0",
        "yardline": "2",
        "score_on_play": "No",
        "subplays": {"subplay": [{"type": kind, "order": "1"}]},
    }
    summary, _ = _cbs_nfl_to_espn_summary([*ordered[:at], bare, *ordered[at + 1 :]], drives, scoreboard, CLE_JAX_ROW)
    rows, before = _rows(summary), _rows(usual)
    assert len(rows) == len(before)
    scored = next(p for p in rows if "TWO-POINT CONVERSION ATTEMPT" in p["text"])
    was = next(p for p in before if p["id"] == scored["id"])
    assert scored["type"] == was["type"]
    assert scored["homeScore"] + scored["awayScore"] == was["homeScore"] + was["awayScore"] - 1 + made


@pytest.mark.parametrize(
    ("types", "yards", "text", "expected"),
    [
        # CBS files a third of its sacks as incomplete passes for no yards (4015474992612)
        (["IncompletePass"], [0], "M.Trubisky sacked at PIT 27 for -9 yards (J.Allen).", -9),
        (["IncompletePass", "Sack"], [0, 0], "J.Goff sacked at DET 45 for -5 yards (N.Bosa).", -5),
        (["Sack"], [-4], "D.Jones sacked at NYG 30 for -4 yards (A.Hutchinson).", -4),
        (
            ["Sack", "FumbleReturn"],
            [0, 0],
            "D.Jones sacked at NYG 30 for -4 yards. FUMBLES, RECOVERED by DET-A.Hutchinson.",
            0,
        ),
        (["IncompletePass"], [0], "J.Goff pass incomplete short right to A.St. Brown.", 0),
        # a blocked punt run back (401671719002487)
        (["BlockedPunt", "BlockedPuntReturn"], [0, 21], "R.Stonehouse punt is BLOCKED by D.Hardy.", 21),
        # a sack a replay took back
        (
            ["IncompletePass"],
            [0],
            "J.Goff sacked at DET 45 for -5 yards. The play was REVERSED. J.Goff pass incomplete short right.",
            0,
        ),
        # the advance after a muff is no return (401030748003914)
        (
            ["Kickoff", "KickReturn", "FumbleReturn"],
            [61, 0, -4],
            "K.Fairbairn kicks 61 yards from HOU 35 to BUF 4. T.Jones MUFFS catch RECOVERED by HOU-L.Miller at BUF 9. "
            "L.Miller to BUF 13 for -4 yards.",
            0,
        ),
        (
            ["Interception", "InterceptionReturn"],
            [0, 17],
            "J.Goff pass INTERCEPTED by K.Byard at TEN 20. K.Byard to TEN 37 for 17 yards.",
            17,
        ),
        (
            ["Kickoff", "KickReturn"],
            [65, 22],
            "J.Myers kicks 65 yards from SEA 35 to ATL 0. A.Smith to ATL 22 for 22 yards.",
            22,
        ),
        # the return that ended in a fumble is told, not booked
        (
            ["Kickoff", "FumbleReturn"],
            [62, 0],
            "J.Myers kicks 62 yards from SEA 35 to ATL 3. A.Smith to ATL 21 for 18 yards. FUMBLES, RECOVERED by SEA-B.Wagner.",
            18,
        ),
        # and ends where the ball was recovered, as the NFL and ESPN book it (26663166 play 41)
        (
            ["Kickoff", "FumbleReturn"],
            [64, 0],
            "Y.Koo kicks 64 yards from ATL 35 to SF 1. J.Hasty to SF 16 for 15 yards (Q.Ollison). FUMBLES (Q.Ollison) - "
            "RECOVERED by ATL-R.Grant at SF 14. R.Grant to SF 12 for 2 yards (R.Cracraft).",
            13,
        ),
        # or went out (29377339 play 2767)
        (
            ["Kickoff", "FumbleReturn"],
            [62, 0],
            "M.Wright kicks 62 yards from KC 35 to LV 3. D.Turner to LV 31 for 28 yards (C.Conner). FUMBLES (C.Conner) - "
            "ball out of bounds at LV 30. LV-D.Turner was injured during the play.",
            27,
        ),
        # a ball that rolled on toward the kicker's goal costs nothing (29327413 play 2514)
        (
            ["Kickoff", "FumbleReturn"],
            [65, 0],
            "J.Moody kicks 65 yards from SF 35 to GB 0. K.Nixon to SF 27 for 73 yards (D.Flannigan-Fowles). FUMBLES "
            "(D.Flannigan-Fowles) - recovered by GB-Er.Wilson at SF 20.",
            73,
        ),
        # after a lateral the told yards are not the run that was fumbled (3115781 play 4390)
        (
            ["Kickoff", "FumbleReturn"],
            [34, 0],
            "Y.Koo kicks 34 yards from ATL 35 to SF 31. D.Samuel to SF 15 for -16 yards. Lateral to R.James Jr. to SF 22 "
            "for 7 yards. Lateral to R.Mostert to SF 22 for no gain. FUMBLES touched at SF 3 RECOVERED by ATL-O.Zaccheaus "
            "at SF 0. TOUCHDOWN.",
            -16,
        ),
    ],
)
def test_stat_yardage_is_what_espn_books(types, yards, text, expected):
    from sportsdataverse.nfl.cbs_pbp.to_espn_summary import _stat_yardage

    subplays = [{"type": kind, "body": {"yards_on_play": str(y)}} for kind, y in zip(types, yards)]
    assert _stat_yardage(types, subplays, "1", text) == expected


def _told(*rows):
    """Made-up rows in place of the stored game from its first run on: the rows they give, and the points after each.

    A row is ``(description, subplay types, their clubs, fields)``. ``{offense}`` and ``{defense}`` in a description
    are the clubs' codes, and points are ``(offense, defense)``.
    """
    plays, drives, scoreboard = _bodies(_load())
    ordered = sorted(plays, key=lambda p: int(p["id"]))
    at = next(i for i, p in enumerate(ordered) if p["subplays"]["subplay"][0]["type"] == "Rush")
    home, away = str(scoreboard["hometeam"]["id"]), str(scoreboard["awayteam"]["id"])
    offense = str(ordered[at]["team_in_possession"])
    club = {"offense": offense, "defense": away if offense == home else home}
    code = {"offense": "JAX" if offense == home else "CLE", "defense": "CLE" if offense == home else "JAX"}
    made = []
    for n, (description, types, clubs, fields) in enumerate(rows):
        body = {"yards_to_endzone": "42", "yards_on_play": "0"}
        subplays = [{"type": t, "body": {**body, "team_in_possession": club[c]}} for t, c in zip(types, clubs)]
        row = {**ordered[at], "id": str(int(ordered[at]["id"]) + 20 * n), "description": description.format(**code)}
        made.append({**row, "score_on_play": "No", "subplays": {"subplay": subplays}, **fields})
        made[-1].pop("score_type", None)
    summary, _ = _cbs_nfl_to_espn_summary([*ordered[:at], *made], drives, scoreboard, CLE_JAX_ROW)
    told = [r for r in _rows(summary) if any(r["id"].endswith(str(m["id"])) for m in made)]
    points = [(r["homeScore"], r["awayScore"]) for r in told]
    return told, points if offense == home else [p[::-1] for p in points]


def _scored(description, types, clubs, **row):
    """One scoring row: its type, and the points after it."""
    told, points = _told((description, types, clubs, {"score_on_play": "Yes", **row}))
    return told[-1]["type"]["text"], points[-1]


def test_a_strip_sack_run_back_scores_for_the_club_that_recovered():
    """CBS names the passer's club on both subplays (401128071, 401220356 and six more sampled games)."""
    text = "D.Haskins sacked at 50 for -8 yards (A.Maddox). FUMBLES (A.Maddox) RECOVERED by {defense}-N.Bradham at {offense} 47. "
    kind, points = _scored(text + "N.Bradham for 47 yards TOUCHDOWN.", ["Sack", "FumbleReturn"], ["offense"] * 2)
    assert (kind, points) == ("Sack Opp Fumble Recovery", (0, 6))


def test_a_safety_is_against_the_club_tackled_in_its_end_zone():
    """A punt returner fumbles into his own end zone (401326569): two points for the punting club."""
    text = "T.Morstead punts 34 yards to {defense} 12. M.Stevenson to {defense} 12 for no gain. FUMBLES - recovered by "
    text += "{defense}-J.Kumerow at {defense} -1. J.Kumerow tackled in End Zone - SAFETY."
    assert _scored(text, ["Punt", "FumbleReturn"], ["offense", "defense"])[1] == (2, 0)


def test_grounding_in_the_end_zone_is_a_safety_cbs_does_not_mark():
    """401220166's, with score_on_play "No"."""
    text = "P.Rivers pass incomplete short left. PENALTY on {offense}-P.Rivers, Intentional Grounding, 0 yards, enforced in End Zone"
    row = (["IncompletePass"], ["offense"])
    assert _scored(text + " SAFETY.", *row, score_on_play="No") == ("Safety", (0, 2))
    assert _scored(text + ".", *row, score_on_play="No")[1] == (0, 0)


@pytest.mark.parametrize(
    ("types", "text", "expected"),
    [
        ([], "A.Rosas kicks onside 25 yards from NYG 35 to DAL 40 out of bounds.", "Kickoff"),
        (["Penalty"], "S.Koch pass short middle to M.Andrews to HOU 39 for -2 yards (A.Moore).", "Pass Reception"),
        (["KickReturn"], "C.Santos kicks 64 yards from CHI 35 to GB 1. K.Hill to GB 24 for 23 yards.", "Kickoff"),
        (["PuntReturn", "Punt"], "C.Bojorquez punts 36 yards to CHI 9. J.Grant to CHI 20 for 11 yards.", "Punt"),
        (["Penalty", "Kickoff"], "J.Fox kicks 65 yards from DET 35 to end zone - Touchback.", "Kickoff"),
        # 401547353662
        (["Undefined", "Touchback"], "J.Fox kicks 65 yards from DET 35 to end zone - Touchback.", "Kickoff"),
        ([], "M.Prater 48 yard field goal is No Good Wide Left.", "Field Goal Missed"),
        # a told foul stays the penalty
        (["Penalty"], "PENALTY on NYG-J.Pugh, False Start, 5 yards, enforced at NYG 30 - No Play.", "Penalty"),
        ([], "END QUARTER 1", "Penalty"),
    ],
)
def test_a_row_listing_no_snap_reads_its_sentence(types, text, expected):
    """CBS lists no snap, or only a foul or a return, on 61 plays of the 605 sampled games that the league counted."""
    from sportsdataverse.nfl.cbs_pbp.to_espn_summary import ESPN_PLAY_TYPES, _espn_type_id

    assert ESPN_PLAY_TYPES[_espn_type_id(types, None, False, text)][0] == expected


TOUCHDOWN = ("T.Etienne left guard for 3 yards TOUCHDOWN.", ["Rush"], ["offense"], {"score_on_play": "Yes"})
TRY = ("C.Little extra point is GOOD Center-R.Matiscik Holder-L.Cooke.", ["PointAfterTouchdown"], ["offense"], {})
KICKOFF = ("C.Little kicks 65 yards from {offense} 35 to end zone Touchback.", ["Kickoff"], ["offense"], {})


def test_a_foul_in_the_end_zone_is_the_fouling_clubs_safety():
    """401873081002014: the defense fell on the ball, and the passer's club batted it."""
    text = "C.Williams sacked at {offense} 2 for -9 yards. FUMBLES, RECOVERED by {defense}-B.Branch at {offense} 1. "
    text += "PENALTY on {offense}-D.Wright, Illegal Bat, 0 yards, enforced in End Zone SAFETY."
    assert _scored(text, ["Sack", "FumbleReturn"], ["offense", "defense"])[1] == (0, 2)


@pytest.mark.parametrize("gave_up", ["offense", "defense"])
def test_the_free_kick_says_whose_safety_it_was(gave_up):
    """CBS can name the sacker's club on the sack (401772854004094)."""
    sack = ("J.Browning sacked in End Zone for -7 yards SAFETY.", ["Sack"], ["offense"], {"score_on_play": "Yes"})
    kick = (f"R.Rehkow kicks 60 yards from {{{gave_up}}} 20 to 50.", ["Kickoff"], [gave_up], {})
    assert _told(sack, kick)[1][0] == ((0, 2) if gave_up == "offense" else (2, 0))


def test_a_safety_told_twice_counts_once():
    """401547427: the ruling, then the play as the league corrected it."""
    text = "G.Minshew sacked in End Zone for -7 yards SAFETY."
    row = (text, ["Sack"], ["offense"], {"score_on_play": "Yes"})
    told, points = _told(row, ("G.Minshew sacked ob in End Zone for -1 yards SAFETY.", *row[1:]))
    assert [r["type"]["text"] for r in told] == ["Safety"]
    assert points == [(0, 2)]
    assert "sacked ob" in told[0]["text"]


def test_a_try_told_as_a_kick_is_worth_one():
    """401128037 files "J.Elliott extra point is good." as a snap on no down from the 2, like its two-point tries."""
    kick = ("J.Elliott extra point is good.", ["CompletePass"], ["offense"], {"down": "0", "yardline": "2"})
    told, points = _told(TOUCHDOWN, kick)
    assert points == [(7, 0)]
    assert "TWO-POINT" not in told[0]["text"]


def test_a_try_the_defense_ran_back_is_its_two_points():
    """401128067 files it as a penalty."""
    text = "D.Carlson extra point is Blocked (T.Kpassagnon). DEFENSIVE TWO-POINT ATTEMPT. C.Ward recovered the blocked "
    told, points = _told(TOUCHDOWN, (text + "kick. ATTEMPT SUCCEEDS.", ["Penalty"], ["offense"], {}))
    assert points == [(6, 2)]


def test_a_touchdown_takes_one_good_try():
    """CBS lists some tries twice (401030787)."""
    assert _told(TOUCHDOWN, TRY, TRY)[1] == [(7, 0)]


@pytest.mark.parametrize("scorer", ["offense", "defense"])
def test_a_good_try_after_another_snap_is_of_a_touchdown_cbs_lost(scorer):
    """The club that kicks off next scored it (401326412, 401030931)."""
    snap = ("T.Bigsby up the middle to 50 for 2 yards.", ["Rush"], ["offense"], {})
    kickoff = (KICKOFF[0].replace("offense", scorer), ["Kickoff"], [scorer], {})
    points = _told(TOUCHDOWN, TRY, KICKOFF, snap, (*TRY[:2], [scorer], {}), kickoff, snap)[1]
    assert points[:3] == [(7, 0)] * 3
    assert points[3:] == ([(14, 0)] * 2 if scorer == "offense" else [(7, 7)] * 2)


def test_a_lost_touchdowns_try_told_twice_counts_once():
    snap = ("T.Bigsby up the middle to 50 for 2 yards.", ["Rush"], ["offense"], {})
    assert _told(TOUCHDOWN, TRY, KICKOFF, snap, TRY, TRY, KICKOFF, TRY, snap)[1][-1] == (14, 0)


def test_a_kickoff_recovered_for_a_touchdown_has_its_own_try():
    """The same kicker's two tries read alike (401547621002825)."""
    text = (
        "C.Ryland kicks 66 yards from {offense} 35 to {defense} 4. M.Mims MUFFS catch - RECOVERED by {offense}-J.Doe "
    )
    recovered = (text + "at 4. TOUCHDOWN.", ["Kickoff"], ["offense"], {"score_on_play": "Yes"})
    assert _told(TOUCHDOWN, TRY, recovered, TRY)[1][-1] == (14, 0)


def test_a_lost_touchdowns_try_with_no_subplay_and_no_kickoff_yet():
    snap = ("T.Bigsby up the middle to 50 for 2 yards.", ["Rush"], ["offense"], {})
    assert _told(snap, (TRY[0], [], ["offense"], {}), snap)[1] == [(0, 0), (7, 0)]


def test_a_free_kick_in_the_next_quarter_of_the_half_says_whose_safety_it_was():
    """CBS can file the sack under the sacker's club (401772854004094)."""
    sack = ("J.Browning sacked in End Zone for -7 yards SAFETY.", ["Sack"], ["defense"], {"score_on_play": "Yes"})
    kick = ("J.Moody kicks 65 yards from {offense} 20 to 50.", ["Kickoff"], ["offense"], {"quarter": "2"})
    assert _told(sack, kick)[1][0] == (0, 2)


def test_a_kickoff_after_halftime_says_nothing_about_a_safety():
    sack = ("J.Dobbs sacked in End Zone for -7 yards SAFETY.", ["Sack"], ["offense"], {"score_on_play": "Yes"})
    third = ("J.Moody kicks 65 yards from {defense} 35 to end zone.", ["Kickoff"], ["defense"], {"quarter": "3"})
    assert _told(sack, third)[1][0] == (0, 2)


def test_a_touchdown_a_flag_took_back_is_no_score():
    """401326388101280 is marked one."""
    text = "J.Hurts pass to D.Goedert for 6 yards, TOUCHDOWN. PENALTY on {defense}-D.Sorensen, Face Mask (15 Yards), 3 "
    assert _scored(text + "yards, enforced. No Play.", ["CompletePass"], ["offense"]) == ("Penalty", (0, 0))


def test_a_return_listed_before_the_pass_scores_for_the_picker():
    """401671727001496, and one in each of five other games of 2021-24."""
    text = "D.Carr pass short left intended for C.Olave INTERCEPTED by T.Andersen at {offense} 47. T.Andersen for 47 yards "
    kind, points = _scored(text + "- TOUCHDOWN.", ["InterceptionReturn", "IncompletePass"], ["defense", "offense"])
    assert (kind, points) == ("Interception Return Touchdown", (0, 6))


def test_a_punt_return_filed_under_the_punter_scores_for_the_returner():
    """401547412001062."""
    text = "J.Stout punts 54 yards to {defense} 19 - Center-T.Ott. C.Jones for 81 yards - TOUCHDOWN."
    assert _scored(text, ["Punt", "PuntReturn"], ["offense", "offense"])[1] == (0, 6)


def test_a_blocked_kick_run_in_scores_for_the_club_that_recovered():
    """401772840004634."""
    text = (
        "C.McLaughlin 43 yard field goal is BLOCKED (W.McDonald). RECOVERED by {defense}-W.McDonald at 50. W.McDonald "
    )
    row = (["MissedFieldGoal", "BlockedFieldGoalReturn"], ["offense", "offense"])
    assert _scored(text + "for 50 yards TOUCHDOWN.", *row)[1] == (0, 6)


def test_a_strip_sack_run_in_without_a_club_scores_for_the_defense():
    """401128042100340."""
    text = "8-D.Jones sacked at {offense} 19 for -10 yards FUMBLES (40-J.Davis). 42-D.Kennard runs 13 yards for a touchdown."
    assert _scored(text, ["Sack", "FumbleReturn"], ["offense", "offense"])[1] == (0, 6)


def test_a_game_numbered_1_2_3_keeps_the_leagues_wording():
    """The older vendor's rewording took the returner off 12 touchdowns (401030716)."""
    plays, drives, scoreboard = _bodies(_load())
    counted = [{**p, "id": str(i)} for i, p in enumerate(sorted(plays, key=lambda p: int(p["id"])), 1)]
    text = "R.Succop kicks 67 yards from CLE 35 to JAX -2. J.Grant for 102 yards TOUCHDOWN."
    kick = next(p for p in counted if p["subplays"]["subplay"][0]["type"] == "Kickoff")
    kick["description"] = text
    summary, _ = _cbs_nfl_to_espn_summary(counted, drives, scoreboard, CLE_JAX_ROW)
    assert any((p.get("text") or "").startswith(text.rstrip(".")) for p in _rows(summary))


def test_a_fouls_yards_go_by_the_club_the_sentence_names():
    """A sixth of 2021's penalty rows have a player's id or 0 where the club's goes (401326442001566)."""
    declined = " PENALTY on {%s}-J.Doe, Illegal Formation, 5 yards, declined."
    for club, other, yards in (("offense", "defense", -10), ("defense", "offense", 10)):
        text = f"PENALTY on {{{club}}}-T.Smith, Holding, 10 yards, enforced at 50 - No Play." + declined % other
        foul = {"type": "Penalty", "body": {"yards_on_play": "10", "team_penalized": "2184437"}}
        told, _ = _told((text, ["Penalty"], ["offense"], {"subplays": {"subplay": [foul]}}))
        assert told[0]["statYardage"] == yards


@pytest.mark.parametrize(
    "snap, gained, returned, yards", [("CompletePass", "8", "0", 8), ("Sack", "-9", "42", 42), ("Sack", "-9", "0", -9)]
)
def test_a_fumble_return_listed_first_keeps_the_yards_espn_books(snap, gained, returned, yards):
    """The snap's yards (401326429004201), but a strip sack's return (401547475002660)."""
    listed = [
        {"type": "FumbleReturn", "body": {"yards_on_play": returned}},
        {"type": snap, "body": {"yards_on_play": gained}},
    ]
    text = f"C.Henne to 50 for {gained} yards. FUMBLES - RECOVERED by {{defense}}-R.Evans at 50."
    told, _ = _told((text, [snap], ["offense"], {"subplays": {"subplay": listed}}))
    assert told[0]["statYardage"] == yards


def test_a_kick_listed_with_only_its_return_belongs_to_the_kicker():
    """Such a row sits in the receiving club's drive (401326325000673), also with a flag (4013263941715)."""
    text = "L.Cooke kicks 64 yards from {defense} 35 to {offense} 1. J.Waddle to {offense} 19 for 18 yards."
    flag = " PENALTY on {offense}-D.Deablo, Offensive Holding, 8 yards, enforced at {offense} 16."
    (run,), _ = _told(("J.Conner up the middle to 50 for 2 yards.", ["Rush"], ["offense"], {}))
    for told, types in ((text, ["KickReturn"]), (text + flag, ["KickReturn", "Penalty"])):
        (kick,), _ = _told((told, types, ["offense"] * len(types), {}))
        assert kick["type"]["text"] == "Kickoff"
        assert kick["start"]["team"]["id"] != run["start"]["team"]["id"]
        assert kick["start"]["yardsToEndzone"] == 65


def test_a_flagged_punt_listed_with_only_its_return_is_a_punt():
    text = "M.Haack punts 45 yards to {defense} 20. J.Waddle to {defense} 30 for 10 yards. "
    text += "PENALTY on {defense}-D.Deablo, Offensive Holding, 10 yards, enforced at {defense} 30."
    (punt,), _ = _told((text, ["PuntReturn", "Penalty"], ["defense", "defense"], {}))
    assert punt["type"]["text"] == "Punt"
    (wiped,), _ = _told((text[:-1] + " - No Play.", ["PuntReturn", "Penalty"], ["defense", "defense"], {}))
    assert wiped["type"]["text"] == "Penalty"


@pytest.mark.parametrize(
    ("types", "ordered", "expected", "text"),
    [
        (["Penalty", "Rush"], ["Rush", "Penalty"], "Rush", "D.Freeman left guard to {defense} 31 for 6 yards."),
        (
            ["Penalty", "PuntReturn", "Punt"],
            ["Punt", "PuntReturn", "Penalty"],
            "Punt",
            "M.Araiza punts 51 yards to {defense} 40. D.Turner to {offense} 43 for 17 yards.",
        ),
    ],
)
def test_a_flag_listed_before_a_play_that_counted_goes_last(types, ordered, expected, text):
    """ESPN types and measures the play (4016716712216); a wiped-out one stays the penalty."""
    from sportsdataverse.nfl.cbs_pbp.subplays import _subplays

    text += " PENALTY on {defense}-J.Tillery, Illegal Use of Hands, 5 yards, enforced at {defense} 31."
    for told, order, kind in ((text, ordered, expected), (text[:-1] + " - No Play.", types, "Penalty")):
        (play,), _ = _told((told, types, ["offense"] * len(types), {}))
        assert play["type"]["text"] == kind
        listed = {"description": told, "subplays": {"subplay": [{"type": t} for t in types]}}
        assert [s["type"] for s in _subplays(listed)] == order


def test_a_named_foul_outranks_the_free_kick_after_a_safety():
    text = "J.Dobbs pass incomplete. PENALTY on {offense}-D.Wright, Offensive Holding, 5 yards, enforced in End Zone SAFETY."
    foul = (text, ["IncompletePass", "Penalty"], ["offense", "offense"], {"score_on_play": "Yes"})
    kick = ("J.Moody kicks 65 yards from {defense} 35 to end zone.", ["Kickoff"], ["defense"], {})
    assert _told(foul, kick)[1][0] == (0, 2)


def test_a_kickoff_past_another_snap_says_nothing_about_a_safety():
    sack = ("J.Dobbs sacked in End Zone for -7 yards SAFETY.", ["Sack"], ["offense"], {"score_on_play": "Yes"})
    snap = "T.Bigsby up the middle to 50 for 2 yards."
    kick = ("J.Moody kicks 65 yards from {defense} 35 to end zone.", ["Kickoff"], ["defense"], {})
    snaps = [["Rush"], [], ["Penalty"], ["Interception"], ["InterceptionReturn"], ["BlockedPunt"], ["FieldGoal"]]
    for types in (*snaps, ["MissedFieldGoal"], ["BlockedFieldGoal"], ["BlockedFieldGoalReturn"]):
        # CBS can list no snap, so its sentence tells it; the rest go by their types
        text = snap if types in ([], ["Penalty"]) else "An unread sentence."
        assert _told(sack, (text, types, ["defense"] * len(types), {}), kick)[1][0] == (0, 2), types


def test_a_kickoff_a_few_notes_after_a_safety_still_says_whose_it_was():
    sack = ("J.Dobbs sacked in End Zone for -7 yards SAFETY.", ["Sack"], ["offense"], {"score_on_play": "Yes"})
    notes = [("An unread sentence.", ["Penalty"], ["defense"], {})] * 3
    kick = ("J.Moody kicks 65 yards from {offense} 35 to end zone.", ["Kickoff"], ["offense"], {})
    assert _told(sack, kick)[1][0] == _told(sack, *notes, kick)[1][0]
    other = ("J.Moody kicks 65 yards from {defense} 35 to end zone.", ["Kickoff"], ["defense"], {})
    assert _told(sack, *notes, other)[1][0] != _told(sack, *notes, kick)[1][0]


def _listed(*subplays):
    """Subplays with their own yards, for a made-up row's fields."""
    return {"subplays": {"subplay": [{"type": t, "body": {"yards_on_play": y}} for t, y in subplays]}}


@pytest.mark.parametrize(
    ("text", "subplays", "expected"),
    [
        # 4013263941715: the return's yards, not the flag's
        (
            "T.Vizcaino kicks 64 yards from {defense} 35 to {offense} 1. K.Drake to {offense} 16 for 15 yards. "
            "PENALTY on {offense}-D.Deablo, Offensive Holding, 8 yards, enforced at {offense} 16.",
            [("Penalty", "8"), ("KickReturn", "15")],
            ("Kickoff", 15),
        ),
        # 4016716712216: the punt's return
        (
            "M.Araiza punts 51 yards to {defense} 40. D.Turner to {offense} 43 for 17 yards. "
            "PENALTY on {offense}-J.Williams, Unnecessary Roughness, 15 yards, enforced at {offense} 43.",
            [("Penalty", "15"), ("Punt", "51"), ("PuntReturn", "17")],
            ("Punt", 17),
        ),
        # 401128079001968: a challenged flag that was taken back
        (
            "K.Cousins pass deep right to L.Treadwell to {defense} 24 for 19 yards (J.Thornhill).",
            [("Penalty", "10")],
            ("Pass Reception", 19),
        ),
        ("J.Conner up the middle to 50 for no gain.", [("Penalty", "10")], ("Rush", 0)),
        # 401873003003284: the flag comes after the return
        (
            "M.Haack punt is BLOCKED by J.Smith, RECOVERED by {defense}-J.Smith at {offense} 14. J.Smith to {offense} 2 "
            "for 12 yards. PENALTY on {offense}-X.Jones, Offensive Holding, 10 yards, declined.",
            [("Penalty", "10"), ("BlockedPunt", "0"), ("BlockedPuntReturn", "12")],
            ("Blocked Punt", 12),
        ),
        # 4013264381804: grounding is an incompletion for the penalty's yards
        (
            "J.Allen pass incomplete short middle. PENALTY on {offense}-J.Allen, Intentional Grounding, 15 yards, "
            "enforced at 44.",
            [("Penalty", "15")],
            ("Pass Incompletion", -15),
        ),
        (
            "J.Conner up the middle to 50 for 2 yards. PENALTY on {offense}-D.Wright, Offensive Holding, 10 yards, "
            "enforced at 48 - No Play.",
            [("Penalty", "10")],
            ("Penalty", -10),
        ),
    ],
)
def test_a_flagged_rows_yards_are_the_plays(text, subplays, expected):
    (play,), _ = _told((text, [], [], _listed(*subplays)))
    assert (play["type"]["text"], play["statYardage"]) == expected


def test_a_play_whose_flag_was_taken_back_starts_where_it_was_snapped():
    """401128079001968: CBS's penalty subplay states where the play ended."""
    text = "K.Cousins pass deep right to L.Treadwell to {defense} 24 for 19 yards (J.Thornhill)."
    body = {"yards_to_endzone": "24", "yards_on_play": "10"}
    run = ("J.Conner up the middle for 1 yard.", ["Rush"], ["offense"], _listed(("Rush", "-1")))
    flag = {"subplays": {"subplay": [{"type": "Penalty", "body": body}]}}
    assert _told((text, [], [], flag))[0][0]["start"]["yardsToEndzone"] == 43
    assert _told(run, (text, [], [], flag))[0][1]["start"]["yardsToEndzone"] == 43


def test_only_a_no_play_keeps_a_penalty_row_from_its_sentence():
    from sportsdataverse.nfl.cbs_pbp.subplays import _told_types

    text = "M.Haack punts 45 yards to CLE 20. PENALTY on CLE-D.Deablo, Offensive Holding, 10 yards, enforced at CLE 20"
    assert list(_told_types(["Penalty"], text + ".")) == ["Punt"]
    assert list(_told_types(["Penalty"], text + " - No Play.")) == ["Penalty"]


def test_a_muffed_punt_the_kickers_recover_keeps_the_drives_spot():
    """CBS can state the spot from the other end, and lists only the return."""
    run = ("J.Conner up the middle for no gain.", ["Rush"], ["offense"], {})
    text = "M.Haack punts 40 yards to {defense} 2. J.Waddle MUFFS catch, RECOVERED by {offense}-X.Smith at {defense} 4."
    body = {"yards_to_endzone": "58", "yards_on_play": "0"}
    punt = (text, [], [], {"subplays": {"subplay": [{"type": "PuntReturn", "body": body}]}})
    _, kicked = _told(run, punt)[0]
    assert (kicked["type"]["text"], kicked["start"]["yardsToEndzone"]) == ("Punt", 42)


def test_a_kickoff_listed_without_its_kick_votes_for_the_receivers_drive():
    """401547534004223, with no drives resource: the kicker's club is not the drive's."""
    from sportsdataverse.nfl.cbs_pbp.to_espn_summary import _drive_teams

    def row(drive, club, kind, text):
        listed = {"subplay": [{"type": kind, "body": {"team_in_possession": club}}]}
        return {"drive_id": drive, "team_in_possession": club, "description": text, "subplays": listed}

    rows = [row("1", "2", "Rush", "up the middle"), row("2", "1", "Touchback", "R.Bullock kicks 50 yards from NYG 50.")]
    assert _drive_teams(rows, None, 2023, lambda play: "1") == {"1": "2", "2": "2"}


def test_a_kickoff_from_midfield_starts_there():
    """401547534004223: "from 50" names no club, and CBS lists only its touchback."""
    text = "R.Bullock kicks 50 yards from 50 to end zone - Touchback."
    (kick,), _ = _told((text, ["Undefined", "Touchback"], ["defense", "defense"], {}))
    assert (kick["type"]["text"], kick["start"]["yardsToEndzone"]) == ("Kickoff", 50)
