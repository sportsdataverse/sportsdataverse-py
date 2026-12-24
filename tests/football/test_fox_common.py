"""League-neutral Fox adapter behavior, on trimmed real captures. Offline: zero network.

The three mutation tests at the bottom are the point of this file: each one re-runs the
projection with one repair disabled and asserts the output goes wrong. A gate that cannot go
red is not a gate.
"""

from __future__ import annotations

import json
import pathlib
import re

import pytest

from sportsdataverse.football import fox_common
from sportsdataverse.football.sources.contract import _validate_summary
from sportsdataverse.cfb.fox_pbp.to_espn_summary import _fox_cfb_to_espn_summary
from sportsdataverse.nfl.fox_pbp.to_espn_summary import _fox_nfl_to_espn_summary

NFL_FIXTURES = pathlib.Path(__file__).resolve().parents[1] / "nfl" / "fixtures" / "fox"
CFB_FIXTURES = pathlib.Path(__file__).resolve().parents[1] / "cfb" / "fixtures" / "fox"


def _load(path):
    return json.loads(path.read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def nfl_final():
    return _load(NFL_FIXTURES / "fox_nfl_401671775.json")


@pytest.fixture(scope="module")
def nfl_row():
    meta = _load(NFL_FIXTURES / "fox_nfl_401671775_meta.json")
    return {
        k: meta[k] for k in ("espn_event_id", "season", "season_type", "week", "home_espn_team_id", "away_espn_team_id")
    }


@pytest.fixture(scope="module")
def nfl_summary(nfl_final, nfl_row):
    summary, _ = _fox_nfl_to_espn_summary(nfl_final, nfl_row)
    return summary


CFB_ROW = {
    "espn_event_id": "401856679",
    "season": 2026,
    "season_type": 2,
    "week": 2,
    "home_espn_team_id": "130",
    "away_espn_team_id": "201",
}


@pytest.fixture(scope="module")
def cfb_final():
    return _load(CFB_FIXTURES / "fox_cfb_401856679.json")


def _live_through(payload, last_id):
    """The same capture re-served exactly as Fox serves a game in progress: cut at ``last_id``
    and the whole ``pbp`` tree reversed."""
    fox = json.loads(json.dumps(payload))
    sections = []
    for section in fox["pbp"]["sections"]:
        groups = []
        for group in section["groups"]:
            plays = [p for p in group["plays"] if int(p["id"]) <= last_id]
            if plays:
                group["plays"] = list(reversed(plays))
                groups.append(group)
        if groups:
            section["groups"] = list(reversed(groups))
            sections.append(section)
    fox["pbp"]["sections"] = list(reversed(sections))
    fox["header"]["eventStatus"] = 1
    return fox


def _plays(summary):
    drives = summary["drives"]
    groupings = list(drives["previous"]) + ([drives["current"]] if drives.get("current") else [])
    return [p for d in groupings for p in d["plays"]]


def test_the_adapted_summary_satisfies_the_processor_and_gop_contract(nfl_summary):
    report = _validate_summary(nfl_summary, "nfl")
    assert report.ok, (report.missing, report.invalid)
    assert report.gop_ok, report.gop_missing
    assert report.n_plays > 100


def test_field_position_is_read_as_an_absolute_coordinate_for_both_offences(nfl_summary):
    """``yardsToEndzone = 100 - pos`` for the away team and ``pos`` for the home team.

    The shipped CFB Fox adapter reads ``yardStart`` *as* yards-to-goal, which is right for one
    side of the ball and mirrored for the other; the tell is that every row's
    ``yardLine`` and ``yardsToEndzone`` would then be equal on both sides.
    """
    home_id = nfl_summary["header"]["competitions"][0]["competitors"][0]["team"]["id"]
    scrimmage = [p for p in _plays(nfl_summary) if p["start"]["down"] and p["start"]["yardLine"] is not None]
    home_rows = [p for p in scrimmage if p["start"]["team"]["id"] == home_id]
    away_rows = [p for p in scrimmage if p["start"]["team"]["id"] != home_id]
    assert home_rows and away_rows
    for play in scrimmage:
        assert 0 <= play["start"]["yardsToEndzone"] <= 100
    assert all(p["start"]["yardsToEndzone"] == 100 - p["start"]["yardLine"] for p in home_rows)
    assert all(p["start"]["yardsToEndzone"] == p["start"]["yardLine"] for p in away_rows)


def test_a_kickoff_is_credited_to_the_kicking_team(nfl_summary):
    """ESPN's convention; the processor flips it back with ``kickoff_vec``. Fox's drive group
    names the **receiving** team, so an unflipped kickoff puts the ball on the wrong side."""
    plays = _plays(nfl_summary)
    kickoffs = [(i, p) for i, p in enumerate(plays) if p["type"]["id"] == "53"]
    assert kickoffs
    for index, kick in kickoffs:
        nxt = next((p for p in plays[index + 1 :] if p["start"]["down"]), None)
        if nxt is not None and nxt["type"]["id"] not in ("8",):
            assert kick["start"]["team"]["id"] != nxt["start"]["team"]["id"]


def test_the_try_is_folded_into_its_touchdown_and_reads_in_espn_grammar(nfl_summary):
    """``NFLPlayProcess`` reads the extra point off the TEXT, case-sensitively."""
    folded = [p for p in _plays(nfl_summary) if p.get("pointAfterAttempt")]
    assert folded
    for play in folded:
        assert play["type"]["abbreviation"] == "TD"
        if play["pointAfterAttempt"]["abbreviation"] == "Extra Point Good":
            assert "extra point is GOOD" in play["text"]
    assert not [p for p in _plays(nfl_summary) if p["type"]["id"] == "PAT"]


def test_period_end_rows_carry_down_and_distance_zero(nfl_summary):
    """Copying the previous snap's state makes ``nfl_pbp``'s duplicate-text filter drop it."""
    enders = [p for p in _plays(nfl_summary) if p["type"]["id"] in ("2", "65", "66")]
    assert enders
    assert all(p["start"]["down"] == 0 and p["start"]["distance"] == 0 for p in enders)


def test_a_tv_timeout_is_an_official_timeout_not_a_charged_one(nfl_summary):
    texts = {p["type"]["text"] for p in _plays(nfl_summary)}
    charged = [p for p in _plays(nfl_summary) if p["type"]["text"] == "Timeout"]
    assert "Official Timeout" in texts
    # every charged timeout names the club that called it, which is how the processor debits it
    assert charged and all("Timeout #" in p["text"] for p in charged)


def test_every_play_team_id_is_one_of_the_two_espn_ids(nfl_summary):
    ids = {c["team"]["id"] for c in nfl_summary["header"]["competitions"][0]["competitors"]}
    for play in _plays(nfl_summary):
        assert str(play["start"]["team"]["id"]) in ids
        assert play["end"].get("team", {}).get("id") is None or str(play["end"]["team"]["id"]) in ids


def test_the_mascot_is_never_empty(nfl_summary):
    """An empty ``team.name`` is contained in every string, so it charges every timeout to both."""
    for competitor in nfl_summary["header"]["competitions"][0]["competitors"]:
        assert competitor["team"]["name"]
        assert competitor["team"]["abbreviation"]


# ------------------------------------------------------------------ live / newest-first order
@pytest.mark.parametrize("label", ["early", "mid", "late"])
def test_a_live_poll_is_re_sorted_and_its_open_drive_states_no_outcome(label, nfl_row):
    """Fox serves the whole pbp tree newest-first until FINAL (291 captured polls).

    These fixtures are those raw polls, unmodified.
    """
    payload = _load(NFL_FIXTURES / f"fox_nfl_live_{label}.json")
    feed_order = [int(p["id"]) for s in payload["pbp"]["sections"] for g in s["groups"] for p in g["plays"]]
    assert feed_order != sorted(feed_order), "fixture is not newest-first; it cannot prove the re-sort"
    row = dict(nfl_row, espn_event_id="401872932", home_espn_team_id="2", away_espn_team_id="8")
    summary, notes = _fox_nfl_to_espn_summary(payload, row)
    plays = _plays(summary)
    assert [int(p["sequenceNumber"]) for p in plays] == sorted(int(p["sequenceNumber"]) for p in plays)
    assert _validate_summary(summary, "nfl").ok
    assert summary["drives"].get("current"), "an unfinished game must expose an open drive"
    assert summary["drives"]["current"]["result"] == "In Progress"
    assert summary["drives"]["current"]["isScore"] is False
    assert any("drives.current" in n for n in notes)
    assert summary["header"]["competitions"][0]["status"]["type"]["completed"] is False
    last = plays[-1]
    if last["type"]["id"] in fox_common._KEEPS_THE_BALL and last["statYardage"]:
        # the newest row is the one Game on Paper renders; its end must come from its own
        # yardage, not from its own start (which would say the ball never moved)
        assert last["end"]["yardsToEndzone"] == last["start"]["yardsToEndzone"] - last["statYardage"]


def test_the_final_of_the_same_game_is_served_oldest_first(nfl_final):
    feed_order = [int(p["id"]) for s in nfl_final["pbp"]["sections"] for g in s["groups"] for p in g["plays"]]
    assert feed_order == sorted(feed_order)


def test_a_drive_that_lost_ground_reports_negative_yards(nfl_summary, cfb_final):
    """MUTATION TARGET -- a greedy ``\\D+`` in the drive-subtitle regex eats the minus sign.

    ``drives[].yards`` is what Game on Paper prints in the drive chart, and a drive that lost
    ground then read as a gain of the same size (88 of the drives in the evidence capture
    state negative yardage).
    """
    summary, _ = _fox_cfb_to_espn_summary(cfb_final, CFB_ROW)
    drives = nfl_summary["drives"]["previous"] + summary["drives"]["previous"]
    negative = [d for d in drives if re.search(r"-\d+ yards?", str(d["description"] or ""))]
    assert negative, "the fixtures no longer carry a drive that lost ground"
    for drive in negative:
        assert drive["yards"] < 0, drive["description"]


def test_the_last_snap_of_a_half_does_not_end_at_the_next_half_kickoff(nfl_summary):
    """MUTATION TARGET -- reading the end state through ``End of Half``.

    The next snap after halftime is a kickoff in the other direction, so reading through the
    boundary gave the clock-killing kneel an end spot of 65 yards to the goal in the
    **receiving** team's frame: 33 of the 41 halves in the evidence capture, against 3 of 41
    in ESPN's own summaries of the same games.
    """
    plays = _plays(nfl_summary)
    index = next(i for i, p in enumerate(plays) if p["type"]["text"] == "End of Half")
    last = [p for p in plays[:index] if p["type"]["text"] not in fox_common._STOPPAGE][-1]
    assert last["end"]["team"]["id"] == last["start"]["team"]["id"]
    assert last["end"]["yardsToEndzone"] == last["start"]["yardsToEndzone"] - last["statYardage"]


def test_a_live_poll_ending_on_a_failed_fourth_down_turns_the_ball_over(cfb_final):
    """MUTATION TARGET -- ``_trailing_end`` keeping the offense's frame on a fourth-down stop.

    The newest row of a live poll is the row Game on Paper renders. ESPN writes a turnover on
    downs in the DEFENSE's frame at 1st & 10 (51 of 51 such rows in the capture's ESPN
    summaries); keeping the offense's puts the ball ~100 yards from where it is.
    """
    summary, _ = _fox_cfb_to_espn_summary(_live_through(cfb_final, 167), CFB_ROW)
    last = _plays(summary)[-1]
    assert last["start"]["down"] == 4 and last["statYardage"] < last["start"]["distance"]
    assert last["start"]["team"]["id"] == CFB_ROW["away_espn_team_id"]
    assert last["end"]["team"]["id"] == CFB_ROW["home_espn_team_id"]
    assert (last["end"]["down"], last["end"]["distance"]) == (1, 10)
    assert last["end"]["yardsToEndzone"] == 100 - last["start"]["yardsToEndzone"]
    # a fourth down the offense CONVERTS keeps the ball, so the flip must not be unconditional
    converted = [
        p
        for p in _plays(summary)
        if p["start"]["down"] == 4 and p["type"]["id"] in fox_common._KEEPS_THE_BALL and p is not last
    ]
    for play in converted:
        if (play["statYardage"] or 0) >= (play["start"]["distance"] or 0):
            assert play["end"]["team"]["id"] == play["start"]["team"]["id"]


# --------------------------------------------------------------------------------- mutations
def test_mutation_pat_folded_onto_the_preceding_row_breaks_the_scoreboard(nfl_final, nfl_row, monkeypatch):
    """The #540 defect: anchoring the try on ``emitted[-1]`` instead of the newest touchdown.

    This fixture is chosen because a **penalty row sits between** a touchdown and its try -- on
    a game whose tries are all adjacent the mutation passes, which is exactly how the original
    defect shipped green.
    """
    good = _fox_nfl_to_espn_summary(nfl_final, nfl_row)[0]
    non_adjacent = [
        i
        for i, p in enumerate(_plays(good))
        if p.get("pointAfterAttempt") and i and _plays(good)[i - 1]["type"]["abbreviation"] != "TD"
    ]
    assert non_adjacent, "fixture no longer carries a try whose touchdown is not the row before it"
    for play in _plays(good):
        if play.get("pointAfterAttempt"):
            assert play["scoringPlay"] is True and play["type"]["abbreviation"] == "TD"

    monkeypatch.setattr(fox_common, "_fold_target", lambda emitted, last_touchdown: emitted[-1])
    mutated = _fox_nfl_to_espn_summary(nfl_final, nfl_row)[0]
    landed_on_a_non_touchdown = [
        p for p in _plays(mutated) if p.get("pointAfterAttempt") and p["type"]["abbreviation"] != "TD"
    ]
    assert landed_on_a_non_touchdown, "the mutation did not move a try off its touchdown"


def test_mutation_not_sorting_the_feed_wrecks_a_live_poll(nfl_row, monkeypatch):
    """Disable the newest-first re-sort; a live poll must then come out wrong."""
    payload = _load(NFL_FIXTURES / "fox_nfl_live_mid.json")
    row = dict(nfl_row, espn_event_id="401872932", home_espn_team_id="2", away_espn_team_id="8")
    good = _fox_nfl_to_espn_summary(payload, row)[0]

    original = fox_common._flatten

    def unsorted_flatten(fox):
        rows = original(fox)
        return list(reversed(rows))  # feed order for a live payload

    monkeypatch.setattr(fox_common, "_flatten", unsorted_flatten)
    mutated = _fox_nfl_to_espn_summary(payload, row)[0]
    good_order = [int(p["sequenceNumber"]) for p in _plays(good)]
    mutated_order = [int(p["sequenceNumber"]) for p in _plays(mutated)]
    assert good_order == sorted(good_order)
    assert mutated_order != good_order


def test_mutation_taking_the_period_from_the_section_misfiles_the_quarter_end_row(nfl_final, nfl_row, monkeypatch):
    """Fox files a drive under the quarter it ENDS in, so the section title is wrong for the
    "End Quarter N" row of every quarter -- which is what zeroes the lagged end clock."""
    good = _fox_nfl_to_espn_summary(nfl_final, nfl_row)[0]
    good_periods = [(p["type"]["id"], p["period"]["number"]) for p in _plays(good) if p["type"]["id"] in ("2", "65")]
    assert good_periods

    def section_period(play, previous, section_period_value):
        return section_period_value

    monkeypatch.setattr(fox_common, "_period_of", section_period)
    mutated = _fox_nfl_to_espn_summary(nfl_final, nfl_row)[0]
    mutated_periods = [
        (p["type"]["id"], p["period"]["number"]) for p in _plays(mutated) if p["type"]["id"] in ("2", "65")
    ]
    assert mutated_periods != good_periods


def test_a_float_id_map_row_adapts_exactly_like_the_text_row(nfl_final, nfl_row):
    """B-GB-22: ``str(401671775.0)`` is ``"401671775.0"``, which matches no ESPN event or team id.
    A pandas-built id-map row carries its ids as floats."""
    floats = {**nfl_row, **{k: float(nfl_row[k]) for k in ("espn_event_id", "home_espn_team_id", "away_espn_team_id")}}
    good = _fox_nfl_to_espn_summary(nfl_final, nfl_row)[0]
    adapted = _fox_nfl_to_espn_summary(nfl_final, floats)[0]
    assert adapted["header"]["id"] == "401671775"
    assert {p["start"]["team"]["id"] for p in _plays(adapted)} <= {"22", "26"}
    assert json.dumps(adapted, sort_keys=True) == json.dumps(good, sort_keys=True)


def test_a_nan_team_id_is_missing_not_the_text_nan(nfl_final, nfl_row):
    """A missing id in a pandas row is NaN; ``str`` made it ``"nan"`` and the "no ESPN team ids" guard passed."""
    with pytest.raises(ValueError, match="states no ESPN team ids"):
        _fox_nfl_to_espn_summary(nfl_final, {**nfl_row, "home_espn_team_id": float("nan")})


def test_a_missing_team_id_is_missing_not_the_text_none(nfl_final, nfl_row):
    """``.get()`` of an absent key is None; ``str`` made it ``"None"`` and the "no ESPN team ids" guard passed."""
    row = {k: v for k, v in nfl_row.items() if k != "away_espn_team_id"}
    with pytest.raises(ValueError, match="states no ESPN team ids"):
        _fox_nfl_to_espn_summary(nfl_final, row)


@pytest.mark.parametrize("play_id", [2, 3, 4, 5, 6])
def test_live_down_and_distance_match_the_next_fox_title(cfb_final, play_id):
    """Michigan at Oklahoma, 401856679. Include a conversion, incompletion and sack."""
    live, _ = _fox_cfb_to_espn_summary(_live_through(cfb_final, play_id), CFB_ROW)
    final, _ = _fox_cfb_to_espn_summary(cfb_final, CFB_ROW)
    end = _plays(live)[-1]["end"]
    following = _plays(final)[play_id]["start"]
    for key in ("down", "distance", "yardsToEndzone"):
        assert end[key] == following[key]
