"""NFL-side Fox adapter: id resolution, no-coverage detection and dispatch wiring. Zero network."""

from __future__ import annotations

import copy
import json
import pathlib

import polars as pl
import pytest

from sportsdataverse.football.sources.dispatch import SourceUnavailable, _process_game
from sportsdataverse.nfl.fox_pbp.game_id import _FOX_TEAM_BY_ESPN, _resolve_fox_game_id, _segment_ids
from sportsdataverse.nfl.fox_pbp.to_espn_summary import _fox_adapter, _resolve_fox_event_id

FIXTURES = pathlib.Path(__file__).resolve().parents[1] / "fixtures" / "fox"


def _load(name):
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def meta():
    return _load("fox_nfl_401671775_meta.json")


@pytest.fixture(scope="module")
def row(meta):
    return {
        k: meta[k] for k in ("espn_event_id", "season", "season_type", "week", "home_espn_team_id", "away_espn_team_id")
    }


class _Ctx:
    def __init__(self, payload=None, idmap_row=None, odds_override=None):
        self.payload = payload
        self.idmap_row = idmap_row
        self.participants = None
        self.odds_override = odds_override


# --------------------------------------------------------------------------- id resolution
def test_the_franchise_table_covers_every_club_and_maps_one_to_one():
    assert len(_FOX_TEAM_BY_ESPN) == 32
    assert len(set(_FOX_TEAM_BY_ESPN.values())) == 32


def test_segment_ids_follow_foxs_season_week_type_shape():
    assert _segment_ids(2026, 2, 1) == ["2026-1-1"]  # regular season
    assert _segment_ids(2026, 1, 2) == ["2026-2-3"]  # preseason
    # ESPN numbers the Pro Bowl 4 and the Super Bowl 5; Fox has no Pro Bowl and calls the
    # Super Bowl week 4, so the mapped week leads and the other postseason weeks follow
    assert _segment_ids(2025, 3, 5)[0] == "2025-4-2"
    assert set(_segment_ids(2025, 3, 5)) == {"2025-1-2", "2025-2-2", "2025-3-2", "2025-4-2"}
    assert _segment_ids(2026, 2, None) == []


def test_a_stored_fox_event_id_wins_and_costs_no_request():
    def explode(path):  # pragma: no cover - must never be called
        raise AssertionError(f"resolution fetched {path} although the id map stated one")

    assert _resolve_fox_event_id({"fox_event_id": "11187"}, transport=explode) == ("11187", "idmap")


def test_the_week_scoreboard_resolves_the_id_from_the_fox_team_pair(meta):
    """The leg that has to work in an ESPN outage: Fox's own schedule, joined on Fox team ids."""
    calls = []

    def transport(path):
        calls.append(path)
        return {
            "sectionList": [
                {
                    "id": "s",
                    "events": [
                        {
                            "contentUri": "football/nfl/events/99999",
                            "entityLink": {
                                "layout": {
                                    "tokens": {
                                        "id": "99999",
                                        "homeUri": "football/nfl/teams/1",
                                        "awayUri": "football/nfl/teams/2",
                                    }
                                }
                            },
                            "upperTeam": {"uri": "football/nfl/teams/2"},
                            "lowerTeam": {"uri": "football/nfl/teams/1"},
                        },
                        {
                            "contentUri": "football/nfl/events/10625",
                            "entityLink": {
                                "layout": {
                                    "tokens": {
                                        "id": "10625",
                                        "homeUri": f"football/nfl/teams/{_FOX_TEAM_BY_ESPN[meta['home_espn_team_id']]}",
                                        "awayUri": f"football/nfl/teams/{_FOX_TEAM_BY_ESPN[meta['away_espn_team_id']]}",
                                    }
                                }
                            },
                            "upperTeam": {"uri": f"football/nfl/teams/{_FOX_TEAM_BY_ESPN[meta['away_espn_team_id']]}"},
                            "lowerTeam": {"uri": f"football/nfl/teams/{_FOX_TEAM_BY_ESPN[meta['home_espn_team_id']]}"},
                        },
                    ],
                }
            ]
        }

    fox_id, provenance = _resolve_fox_event_id(
        {
            "season": meta["season"],
            "season_type": meta["season_type"],
            "week": meta["week"],
            "home_espn_team_id": meta["home_espn_team_id"],
            "away_espn_team_id": meta["away_espn_team_id"],
        },
        transport=transport,
    )
    assert (fox_id, provenance) == (meta["fox_event_id"], "scores_segment:2024-12-1")
    assert calls == ["nfl/league/scores-segment/2024-12-1"]


def test_a_failed_segment_is_a_miss_and_the_postseason_tries_its_neighbours():
    """ESPN's Super Bowl (postseason week 5) is Fox's week 4; a segment that raises is skipped."""
    calls = []

    def transport(path):
        calls.append(path)
        if path.endswith("2025-4-2"):
            raise TimeoutError("segment down")
        return (
            {
                "sectionList": [
                    {
                        "events": [
                            {
                                "contentUri": "football/nfl/events/11187",
                                "entityLink": {
                                    "layout": {
                                        "tokens": {
                                            "id": "11187",
                                            "homeUri": "football/nfl/teams/4",
                                            "awayUri": "football/nfl/teams/14",
                                        }
                                    }
                                },
                            }
                        ]
                    }
                ]
            }
            if path.endswith("2025-1-2")
            else {"sectionList": []}
        )

    assert _resolve_fox_game_id(2025, 3, 5, "17", "26", transport=transport) == ("11187", "scores_segment:2025-1-2")
    assert calls[:2] == ["nfl/league/scores-segment/2025-4-2", "nfl/league/scores-segment/2025-1-2"]


def test_an_unlisted_game_resolves_to_nothing_rather_than_a_guess(meta):
    """Fox's scoreboard not carrying the game is a miss, never an invented id."""
    fox_id, provenance = _resolve_fox_event_id(
        {
            "season": 2026,
            "season_type": 2,
            "week": 1,
            "home_espn_team_id": meta["home_espn_team_id"],
            "away_espn_team_id": meta["away_espn_team_id"],
        },
        transport=lambda path: {"sectionList": []},
    )
    assert (fox_id, provenance) == (None, "unresolved")


def test_a_row_with_no_team_ids_never_reaches_the_network():
    def explode(path):  # pragma: no cover
        raise AssertionError("resolution fetched a segment without knowing both clubs")

    assert _resolve_fox_event_id({"season": 2026, "season_type": 2, "week": 1}, transport=explode)[0] is None


# ------------------------------------------------------------------------------ no coverage
def test_a_game_below_the_2024_play_floor_hands_over_by_shape(row):
    """Fox answers HTTP 200 with the ``pbp`` key simply absent -- never a 404."""
    payload = _load("fox_nfl_no_coverage.json")
    meta = _load("fox_nfl_no_coverage_meta.json")
    assert payload["header"]["leftTeam"]["name"], "the no-coverage fixture must carry a real header"
    with pytest.raises(SourceUnavailable, match="carries no play-by-play"):
        _fox_adapter(
            "nfl",
            int(meta["espn_event_id"]),
            _Ctx(
                payload=payload,
                idmap_row=dict(
                    row,
                    **{
                        "espn_event_id": meta["espn_event_id"],
                        "home_espn_team_id": meta["home_espn_team_id"],
                        "away_espn_team_id": meta["away_espn_team_id"],
                    },
                ),
            ),
        )


def test_an_empty_body_is_a_failed_request_not_a_game_without_coverage(row):
    """An empty injected payload is not a game without coverage; the two must not read alike."""
    with pytest.raises(SourceUnavailable, match="no event payload"):
        _fox_adapter("nfl", 1, _Ctx(payload={}, idmap_row=row))


def test_a_row_without_espn_team_ids_hands_over(row):
    payload = _load("fox_nfl_401671775.json")
    stripped = {k: v for k, v in row.items() if not k.endswith("espn_team_id")}
    with pytest.raises(SourceUnavailable, match="no ESPN team ids"):
        _fox_adapter("nfl", int(row["espn_event_id"]), _Ctx(payload=payload, idmap_row=stripped))


# --------------------------------------------------------------------------------- dispatch
def test_dispatch_serves_the_game_from_fox_with_provenance(row):
    payload = _load("fox_nfl_401671775.json")
    served = _process_game(
        "nfl",
        int(row["espn_event_id"]),
        source="fox",
        fallthrough=False,
        payloads={"fox": payload},
        idmap_row=row,
        odds_override={"gameSpread": 1.5, "overUnder": 46.5, "homeFavorite": True, "gameSpreadAvailable": True},
    )
    assert served.provenance["served"] == "fox"
    assert served.provenance["contract"]["ok"]
    assert served.provenance["native_ids"]["fox_id_resolved_by"] == "payload"
    assert served.provenance["lossy_columns"], "the Fox NFL losses must be declared in the contract"
    assert served.plays_frame.height > 100
    assert served.plays_frame["EPA"].null_count() < served.plays_frame.height


def test_the_odds_payload_yields_the_closing_line(row):
    from sportsdataverse.football.fox_common import _fox_odds_override

    odds = _load("fox_nfl_401671775_odds.json")
    payload = _load("fox_nfl_401671775.json")
    home_name = payload["header"]["rightTeam"]["imageAltText"]
    resolved = _fox_odds_override(odds, home_name)
    assert resolved["gameSpreadAvailable"] is True
    assert resolved["overUnderAvailable"] is True  # the override returns only with a total (R895-6)
    assert resolved["gameSpread"] > 0 and resolved["overUnder"] > 0
    assert isinstance(resolved["homeFavorite"], bool)
    # a payload with no six-pack is a miss, never a made-up line
    assert _fox_odds_override({}, home_name) is None
    assert _fox_odds_override(odds, None) is None


#: supp-012: observed 2026-10-11 against ESPN's own summary of 401671775 (170 / 157 plays, 139 paired):
#: agreement type.* .9640, rush .9856, pass .9712, start.yardLine / end.pos_team.id / td_play 1.0; corr
#: EP_start 1.0, EP_end .9740, EPA .9308, wp_before .9998, wp_after .9938. Floors, never lowered.
ESPN_REFERENCE_PINNED = {
    "paired_share": 0.99,
    "agreement": {
        "type.id": 0.96,
        "type.text": 0.96,
        "type.abbreviation": 0.96,
        "start.yardLine": 0.99,
        "end.pos_team.id": 0.99,
        "rush": 0.98,
        "pass": 0.97,
        "td_play": 0.99,
    },
    "correlation": {"EP_start": 0.999, "EP_end": 0.97, "EPA": 0.93, "wp_before": 0.999, "wp_after": 0.99},
}


def test_fox_nfl_espn_reference_parity(row):
    """Fox NFL vs the ESPN summary of the same game (supp-012): per-play floors."""
    from tests.football.sources._espn_reference import espn_reference_report

    odds = {"gameSpread": 1.5, "overUnder": 46.5, "homeFavorite": True, "gameSpreadAvailable": True}
    report = espn_reference_report("nfl", int(row["espn_event_id"]), "fox", _load("fox_nfl_401671775.json"), row, odds)
    assert report.check(ESPN_REFERENCE_PINNED) == [], report.gates()
    print("FOX_NFL_ESPN_REFERENCE_OK", report.gates()["paired_share"])


# ------------------------------------------------------- classification and end-state edges (3.5)
def _adapted(name, espn_id, home, away):
    from sportsdataverse.nfl.fox_pbp.to_espn_summary import _fox_nfl_to_espn_summary

    row = {"espn_event_id": espn_id, "home_espn_team_id": home, "away_espn_team_id": away}
    summary, _ = _fox_nfl_to_espn_summary(_load(name), row)
    drives = summary["drives"]["previous"] + ([summary["drives"]["current"]] if "current" in summary["drives"] else [])
    return summary, [p for d in drives for p in d["plays"]]


def test_no_play_penalty_rows_classify_as_penalties():
    """NYG @ DAL 2025 wk 2 (Fox 10777): the two event-less Delay of Game rows are ESPN type 8.

    ESPN's own summary of 401772834 types both ``8`` and starts them where the flag fell
    (4th & 5 at DAL 10, and 4th & 5 with 57 to go in OT); the fallback used to type them
    ``2`` End Period with the NEXT snap's spot and down 0.
    """
    _, plays = _adapted("fox_nfl_401772834.json", "401772834", "6", "19")
    # the two rows Fox charges to the club itself ("NYG-NYG"), which carry no event geometry
    delay = [p for p in plays if "on NYG-NYG, Delay" in p["text"] or "on DAL-DAL, Delay" in p["text"]]
    assert [p["type"]["id"] for p in delay] == ["8", "8"]
    assert [(p["start"]["down"], p["start"]["distance"], p["start"]["yardsToEndzone"]) for p in delay] == [
        (4, 5, 10),
        (4, 5, 57),
    ]
    # the end is the next snap's start: the same 4th down, five yards back
    assert [(p["end"]["down"], p["end"]["distance"], p["end"]["yardsToEndzone"]) for p in delay] == [
        (4, 10, 15),
        (4, 10, 62),
    ]
    assert all(p["penalty"]["yards"] == 5 for p in delay)
    assert not any(p["type"]["id"] == "2" and p["period"]["number"] in (3, 5) and "PENALTY" in p["text"] for p in plays)


def test_a_sack_for_a_safety_carries_the_scoring_side():
    """CLE @ JAX 2024 wk 2 (Fox 10431): "Sacked at JAC End Zone ... SAFETY." is a Safety for CLE."""
    _, plays = _adapted("fox_nfl_401671635.json", "401671635", "30", "5")
    (safety,) = [p for p in plays if "SAFETY" in p["text"]]
    assert safety["type"]["id"] == "20"
    assert safety["scoringPlay"] is True
    assert safety["scoringType"]["name"] == "safety"
    before = plays[plays.index(safety) - 1]
    # the two points land on the safety row itself, for the away club (CLE), not on the next drive
    assert safety["awayScore"] == before["awayScore"] + 2
    assert safety["homeScore"] == before["homeScore"]


def test_overtime_boundary_end_state_is_read_from_regulation():
    """SEA @ NE 2024 wk 2 (Fox 10432): regulation ends on a kneel and Fox emits no end-of-Q4 row.

    Reading through the period change gave the kneel the OT kickoff's spot in the kicking
    team's frame (65 to go); ESPN's summary of 401671702 ends it at SEA 23, 77 to go, SEA ball.
    Over the 32 OT games of 2024-25, 23 regulation-ending snaps read into the OT kickoff.
    """
    _, plays = _adapted("fox_nfl_401671702.json", "401671702", "17", "26")
    first_ot = next(i for i, p in enumerate(plays) if p["period"]["number"] == 5)
    kneel = next(p for p in reversed(plays[:first_ot]) if "kneels" in p["text"])
    assert kneel["period"]["number"] == 4
    assert kneel["end"]["team"]["id"] == "26"
    assert kneel["end"]["yardsToEndzone"] == 77
    assert kneel["end"]["yardsToEndzone"] != plays[first_ot]["start"]["yardsToEndzone"]


@pytest.mark.parametrize(
    ("name", "espn_id", "home", "away", "needle", "team", "to_go"),
    [
        # each row's expected end is ESPN's own summary of the game
        ("fox_nfl_401671688.json", "401671688", "12", "27", "Araiza punts 40 yards", "27", 79),  # punt, downed
        ("fox_nfl_401772939.json", "401772939", "14", "25", "Evans kicks 71 yards", "25", 68),  # kickoff, returned
        ("fox_nfl_401671842.json", "401671842", "28", "1", "Patterson 56 yard field goal", "28", 62),  # missed FG
    ],
)
def test_overtime_boundary_a_kick_ending_regulation_ends_with_the_receiver(
    name, espn_id, home, away, needle, team, to_go
):
    """TB @ KC 2024, SF @ LA 2025, ATL @ WAS 2024: regulation ends on a kick, and a kick hands the ball
    over -- ESPN ends each in the receiving team's frame at 1st & 10."""
    _, plays = _adapted(name, espn_id, home, away)
    (kick,) = [p for p in plays if needle in p["text"] and p["period"]["number"] == 4]
    assert (kick["end"]["team"]["id"], kick["end"]["yardsToEndzone"], kick["end"]["down"]) == (team, to_go, 1)


def test_a_muffed_kick_the_kicking_team_recovers_stays_with_it_when_it_is_the_newest_row():
    """CAR @ ATL 2025 (Fox 10766): "Fumble RECOVERED by CAR-N.Brooks at ATL 16" on CAR's kickoff.

    The real final is cut after that row, the shape of a live poll taken at that moment: with no next
    snap the kick's end comes from ``_kick_end``, and ESPN's summary of 401772882 gives the ball to CAR.
    """
    from sportsdataverse.nfl.fox_pbp.to_espn_summary import _fox_nfl_to_espn_summary

    fox = _load("fox_nfl_401772882.json")
    fox["header"]["eventStatus"] = 2
    for section in fox["pbp"]["sections"]:
        for group in section["groups"]:
            group["plays"] = [p for p in group["plays"] if int(p["id"]) <= 100]
    row = {"espn_event_id": "401772882", "home_espn_team_id": "1", "away_espn_team_id": "29"}
    summary, _ = _fox_nfl_to_espn_summary(fox, row)
    drives = summary["drives"]["previous"] + [summary["drives"]["current"]]
    newest = [p for d in drives for p in d["plays"]][-1]
    assert "RECOVERED by CAR" in newest["text"]
    assert newest["end"]["team"]["id"] == "29"


def test_a_live_poll_has_no_winner_and_a_final_has_one():
    """Fox reads ``isLoser: false`` for both clubs on every live poll (B-L59)."""
    live, _ = _adapted("fox_nfl_live_mid.json", "401872932", "2", "8")
    final, _ = _adapted("fox_nfl_401671775.json", "401671775", "26", "22")
    assert [c["winner"] for c in live["header"]["competitions"][0]["competitors"]] == [False, False]
    assert sorted(c["winner"] for c in final["header"]["competitions"][0]["competitors"]) == [False, True]


#: How a pandas-built id-map row carries a missing team id: NaN is truthy, ``pandas.NA`` raises on truthiness.
_MISSING_IDS = pytest.mark.parametrize(
    "missing", [float("nan"), __import__("pandas").NA, None, ""], ids=["nan", "pd_na", "none", "blank"]
)


@_MISSING_IDS
def test_a_missing_team_id_hands_over_whatever_form_it_takes(row, missing):
    """The guard tested raw truthiness: NaN passed (and failed later in the summary), pandas.NA raised."""
    payload = _load("fox_nfl_401671775.json")
    with pytest.raises(SourceUnavailable, match="no ESPN team ids"):
        _fox_adapter(
            "nfl", int(row["espn_event_id"]), _Ctx(payload=payload, idmap_row={**row, "home_espn_team_id": missing})
        )


def test_a_float_id_map_row_resolves_the_fox_id_by_integer_team_ids(row, monkeypatch):
    """B-GB-22: ``str(26.0 or "")`` is "26.0", which is no key of the ESPN -> Fox team table."""
    import sportsdataverse.nfl.fox_pbp.to_espn_summary as adapter_module

    seen = []
    monkeypatch.setattr(
        adapter_module, "_resolve_fox_game_id", lambda *a, **k: seen.append(a[3:5]) or (None, "unresolved")
    )
    floats = {
        **row,
        "home_espn_team_id": float(row["home_espn_team_id"]),
        "away_espn_team_id": float(row["away_espn_team_id"]),
    }
    _resolve_fox_event_id(floats, transport=lambda path: pytest.fail("no request"))
    assert seen == [(row["home_espn_team_id"], row["away_espn_team_id"])]


def test_a_fox_spike_is_an_incompletion_flagged_as_a_spike_with_its_passer(row):
    # Fox marks a spike with a PASS event and "X spikes the ball." (2026 raw); here one fixture incompletion is
    # rewritten into that form and run through the adapter and the processor
    payload = copy.deepcopy(_load("fox_nfl_401671775.json"))
    play = payload["pbp"]["sections"][0]["groups"][2]["plays"][4]
    play["playDescription"] = "K.Murray spikes the ball."
    play["modalPlay"]["play"]["events"] = [{"leftToRight": True, "text": "PASS", "yardEnd": 28, "yardStart": 28}]
    served = _process_game(
        "nfl",
        int(row["espn_event_id"]),
        source="fox",
        fallthrough=False,
        payloads={"fox": payload},
        idmap_row=row,
        odds_override={"gameSpread": 1.5, "overUnder": 46.5, "homeFavorite": True, "gameSpreadAvailable": True},
    )
    spike = served.plays_frame.filter(pl.col("text") == "K.Murray spiked the ball to stop the clock.")
    assert spike.height == 1
    assert spike.select("qb_spike", "completion", "pass_attempt", "passer_player_name").row(0) == (
        1,
        False,
        True,
        "K.Murray",
    )
    assert spike["statYardage"].to_list() == [0]


@pytest.mark.parametrize(
    ("text", "yards"),
    [
        (
            "K.Murray steps back to pass. Pass incomplete. PENALTY on ARI-K.Benson, Offensive Holding, 10 yards, "
            "accepted. No Play. PENALTY on ARI-J.Moore, Offensive Holding, 10 yards, declined.",
            10,
        ),
        # Fox states yards on the declined foul too; listed first with other yards, it is not the one enforced
        (
            "K.Murray steps back to pass. Pass incomplete. PENALTY on ARI-K.Benson, Offensive Holding, 10 yards, "
            "declined. PENALTY on ARI-J.Moore, Offensive Holding, 9 yards, accepted. No Play.",
            9,
        ),
    ],
)
def test_a_fox_play_with_an_accepted_and_a_declined_foul_moves_the_accepted_yards(row, text, yards):
    # Fox writes "..., 10 yards, accepted." where ESPN writes "..., 10 yards, enforced" (2026 raw; no ESPN game does)
    payload = copy.deepcopy(_load("fox_nfl_401671775.json"))
    play = payload["pbp"]["sections"][0]["groups"][2]["plays"][4]
    play["playDescription"] = text
    play["modalPlay"]["play"]["events"] = [{"leftToRight": True, "text": "PEN", "yardEnd": 18, "yardStart": 28}]
    served = _process_game(
        "nfl",
        int(row["espn_event_id"]),
        source="fox",
        fallthrough=False,
        payloads={"fox": payload},
        idmap_row=row,
        odds_override={"gameSpread": 1.5, "overUnder": 46.5, "homeFavorite": True, "gameSpreadAvailable": True},
    )
    foul = served.plays_frame.filter(pl.col("text") == text)
    assert [abs(v) for v in foul["yds_penalty"].to_list()] == [yards]


@pytest.mark.parametrize(
    ("title", "foul", "yards"),
    [
        # an automatic first down, short of the line: only the foul list can give it
        ("2nd & 8 · ARI 28", "Defensive Holding, 5 yards, accepted", 5),
        # Fox's side suffix: still an automatic first down, short of the line
        ("2nd & 18 · ARI 28", "Unnecessary Roughness / Defense, 15 yards, accepted", 15),
        # not an automatic one, past the line: only the line-to-gain arm can give it
        ("2nd & 4 · ARI 28", "Defensive Offside, 5 yards, accepted", 5),
    ],
)
def test_a_fox_defensive_foul_accepted_is_a_first_down_by_penalty(row, title, foul, yards):
    # SEA's foul in Fox's words ("..., accepted" where ESPN writes "..., enforced") gives ARI a first down
    payload = copy.deepcopy(_load("fox_nfl_401671775.json"))
    play = payload["pbp"]["sections"][0]["groups"][2]["plays"][4]
    text = f"K.Murray steps back to pass. PENALTY on SEA-D.Witherspoon, {foul}."
    play["title"], play["playDescription"] = title, text
    play["modalPlay"]["play"]["events"] = [{"leftToRight": True, "text": "PEN", "yardEnd": 28 + yards, "yardStart": 28}]
    served = _process_game(
        "nfl",
        int(row["espn_event_id"]),
        source="fox",
        fallthrough=False,
        payloads={"fox": payload},
        idmap_row=row,
        odds_override={"gameSpread": 1.5, "overUnder": 46.5, "homeFavorite": True, "gameSpreadAvailable": True},
    )
    played = served.plays_frame.filter(pl.col("text") == text)
    assert played.select("start.distance", "first_down_penalty").row(0) == (int(title.split("& ")[1].split(" ")[0]), 1)


def test_a_declined_defensive_foul_then_an_accepted_offensive_one_is_no_first_down(row):
    # 2026: ARI's offside declined, then SEA's own "Unnecessary Roughness / Offense ... accepted": the offense's foul
    # is not the defense's automatic first down (CodeRabbit, #1586)
    payload = copy.deepcopy(_load("fox_nfl_401671775.json"))
    play = payload["pbp"]["sections"][0]["groups"][2]["plays"][4]
    text = (
        "K.Murray pass short right complete. PENALTY on SEA-J.Sweat, Defensive Offside, 5 yards, declined. "
        "PENALTY on ARI-J.Sundell, Unnecessary Roughness / Offense, 15 yards, accepted."
    )
    play["title"], play["playDescription"] = "2nd & 18 · ARI 28", text
    play["modalPlay"]["play"]["events"] = [{"leftToRight": True, "text": "PEN", "yardEnd": 13, "yardStart": 28}]
    served = _process_game(
        "nfl",
        int(row["espn_event_id"]),
        source="fox",
        fallthrough=False,
        payloads={"fox": payload},
        idmap_row=row,
        odds_override={"gameSpread": 1.5, "overUnder": 46.5, "homeFavorite": True, "gameSpreadAvailable": True},
    )
    assert served.plays_frame.filter(pl.col("text") == text)["first_down_penalty"].to_list() == [0]


@pytest.mark.parametrize(
    ("fouls", "first_down", "title"),
    [
        # the defense's foul declined, then the offense's own "Unnecessary Roughness": no first down
        (
            "PENALTY on SEA-J.Sweat, Defensive Offside, 5 yards, declined. "
            "PENALTY on ARI-J.Sundell, Unnecessary Roughness, 15 yards, accepted.",
            0,
            "2nd & 18 · ARI 28",
        ),
        # the offense's foul declined, then the defense's roughing the passer: the offense's first down
        (
            "PENALTY on ARI-J.Sundell, False Start, 5 yards, declined. "
            "PENALTY on SEA-J.Sweat, Roughing the Passer, 15 yards, accepted.",
            1,
            "2nd & 18 · ARI 28",
        ),
        # ESPN's mixed-case form (2010 DEN-SF): "Penalty on DEN..., declined. PENALTY on SF..., enforced"
        (
            "Penalty on ARI-J.Sundell, Illegal Use of Hands, declined. "
            "PENALTY on SEA-J.Sweat, Roughing the Passer, 15 yards, enforced at ARI 28.",
            1,
            "2nd & 18 · ARI 28",
        ),
        # the line-to-gain arm: the defense's offside (not an automatic first down) reaches the line
        (
            "PENALTY on ARI-J.Sundell, False Start, 5 yards, declined. "
            "PENALTY on SEA-J.Sweat, Defensive Offside, 15 yards, accepted. No Play.",
            1,
            "2nd & 10 · ARI 28",
        ),
    ],
)
def test_a_first_down_by_penalty_reads_the_side_of_the_foul_that_gives_it(row, fouls, first_down, title):
    # penalized_team names the first foul; the foul behind the first down may be a later one, on the other side
    payload = copy.deepcopy(_load("fox_nfl_401671775.json"))
    play = payload["pbp"]["sections"][0]["groups"][2]["plays"][4]
    text = f"K.Murray pass short right complete. {fouls}"
    play["title"], play["playDescription"] = title, text
    play["modalPlay"]["play"]["events"] = [{"leftToRight": True, "text": "PEN", "yardEnd": 43, "yardStart": 28}]
    served = _process_game(
        "nfl",
        int(row["espn_event_id"]),
        source="fox",
        fallthrough=False,
        payloads={"fox": payload},
        idmap_row=row,
        odds_override={"gameSpread": 1.5, "overUnder": 46.5, "homeFavorite": True, "gameSpreadAvailable": True},
    )
    assert served.plays_frame.filter(pl.col("text") == text)["first_down_penalty"].to_list() == [first_down]


def test_an_nfl_reversal_is_written_as_espns_reversed_ruling():
    from sportsdataverse.football.fox_common import _overturned, _ruled_play

    # ESPN's NFL text reads "... and the play was REVERSED. <ruling>", and the processor reads only the ruling
    text = (
        "J.Winston steps back to pass. Pass incomplete intended for D.Slayton. The Replay Official reviewed the "
        "runner was down by contact and the play was overturned. J.Winston steps back to pass. Sacked at NYG 44 for "
        "0 yards (G.Stewart; C.Allen)."
    )
    ruling, written, _ = _overturned(text, "nfl")
    assert written.endswith("and the play was REVERSED. " + ruling)
    assert ruling.startswith("J.Winston steps back to pass. Sacked")
    # 2026 game 11287: Fox's INC event was the call's; the ruling is a sack
    assert _ruled_play(ruling, "3", 0) == ("7", 0)
    # fumbles, interceptions and scores keep the events' type
    assert _ruled_play(ruling, "29", 3) == ("29", 3)


def test_an_nfl_reversal_reaches_the_processor_as_the_ruling(row):
    # one fixture incompletion rewritten into Fox's reversal form, through the adapter and nfl_pbp: the catch the
    # replay gave stands (completion, its yards), and the review reads as reversed
    payload = copy.deepcopy(_load("fox_nfl_401671775.json"))
    play = payload["pbp"]["sections"][0]["groups"][2]["plays"][4]
    play["playDescription"] = (
        "K.Murray steps back to pass. Pass incomplete intended for M.Harrison. ARI challenged the pass completion and "
        "the play was overturned. K.Murray pass short right complete. Catch made by M.Harrison for 13 yards. Tackled "
        "by D.Bush at ARI 41."
    )
    play["modalPlay"]["play"]["events"] = [{"leftToRight": True, "text": "INC", "yardStart": 28}]
    served = _process_game(
        "nfl",
        int(row["espn_event_id"]),
        source="fox",
        fallthrough=False,
        payloads={"fox": payload},
        idmap_row=row,
        odds_override={"gameSpread": 1.5, "overUnder": 46.5, "homeFavorite": True, "gameSpreadAvailable": True},
    )
    caught = served.plays_frame.filter(pl.col("text").str.contains("ARI challenged the pass completion"))
    assert caught.height == 1
    assert caught.select("completion", "statYardage", "receiver_player_name").row(0) == (True, 13, "M.Harrison")
    assert "and the play was REVERSED. K.Murray pass" in caught["text"][0]


def test_a_sack_the_defence_recovers_is_espns_sack_opp_fumble_recovery(row):
    # ESPN's NFL feed books it type 80 (2025-26: all 133); the processor folds 80 back by possession, so the
    # processed row is the same lost fumble on a sack the 29 gave before
    payload = copy.deepcopy(_load("fox_nfl_401671775.json"))
    play = payload["pbp"]["sections"][0]["groups"][2]["plays"][4]
    text = (
        "K.Murray steps back to pass. Sacked at ARI 20 for -8 yards (J.Sweat). K.Murray FUMBLES, forced by J.Sweat. "
        "Fumble RECOVERED by SEA-B.Mafe at ARI 20. Tackled by ARI at ARI 18."
    )
    play["playDescription"] = text
    play["modalPlay"]["play"]["events"] = [
        {"leftToRight": True, "text": "SACK", "yardStart": 28, "yardEnd": 20},
        {"leftToRight": True, "text": "RET", "yardStart": 20, "yardEnd": 18},
    ]
    from sportsdataverse.nfl.fox_pbp.to_espn_summary import _fox_nfl_to_espn_summary

    summary, _ = _fox_nfl_to_espn_summary(payload, row)
    plays = [p for d in summary["drives"]["previous"] for p in d["plays"]]
    assert [
        p["type"]["id"] for p in plays if p["text"].startswith("K.Murray sacked at ARI 20 for -8 yards (J.Sweat). ")
    ] == ["80"]
    served = _process_game(
        "nfl",
        int(row["espn_event_id"]),
        source="fox",
        fallthrough=False,
        payloads={"fox": payload},
        idmap_row=row,
        odds_override={"gameSpread": 1.5, "overUnder": 46.5, "homeFavorite": True, "gameSpreadAvailable": True},
    )
    lost = served.plays_frame.filter(pl.col("text").str.starts_with("K.Murray sacked at ARI 20")).row(0, named=True)
    assert (lost["type.text"], lost["orig_play_type"]) == ("Fumble Recovery (Opponent)", "Sack Opp Fumble Recovery")
    assert (lost["sack"], lost["fumble_lost"]) == (True, True)


@pytest.mark.parametrize(
    "tail",
    ["PENALTY on ARI-P.Johnson, Offensive Holding, 10 yards, enforced at ARI 28 - No Play.", "SAFETY."],
)
def test_a_strip_sack_wiped_out_or_scored_as_a_safety_keeps_its_fumble_type(row, tail):
    # neither is a defensive recovery the processor can fold by possession (#1601 review: Fox 11096, 11188)
    payload = copy.deepcopy(_load("fox_nfl_401671775.json"))
    play = payload["pbp"]["sections"][0]["groups"][2]["plays"][4]
    text = (
        "K.Murray steps back to pass. Sacked at ARI 20 for -8 yards (J.Sweat). K.Murray FUMBLES, forced by J.Sweat. "
        f"Fumble RECOVERED by SEA-B.Mafe at ARI 20. {tail}"
    )
    play["playDescription"] = text
    from sportsdataverse.nfl.fox_pbp.to_espn_summary import _fox_nfl_to_espn_summary

    summary, _ = _fox_nfl_to_espn_summary(payload, row)
    plays = [p for d in summary["drives"]["previous"] for p in d["plays"]]
    assert [
        p["type"]["id"] for p in plays if p["text"].startswith("K.Murray sacked at ARI 20 for -8 yards (J.Sweat). ")
    ] == ["29"]


def test_a_lost_fumble_with_no_next_snap_ends_with_the_recovering_side():
    # the newest row of a live poll: without a next snap the end must still be the recovering team's, at the spot the
    # play's last event ends, or the processor folds a type 80 back to "Fumble Recovery (Own)"
    from sportsdataverse.football.fox_common import _trailing_end

    ids = {"away": "22", "home": "26"}
    play = {
        "type": {"id": "80"},
        "_recovered_by": "home",
        "_end_pos": 18,
        "statYardage": -8,
        "start": {"team": {"side": "away"}, "down": 2, "distance": 10, "yardLine": 28, "yardsToEndzone": 72},
    }
    end = _trailing_end(play, ids, "home")
    assert (end["team"]["id"], end["down"], end["distance"], end["yardsToEndzone"]) == ("26", 1, 10, 18)
    assert _trailing_end({**play, "_end_pos": None}, ids, "home")["yardsToEndzone"] == 28  # no events: the snap spot
    assert _trailing_end({**play, "_no_handover": True}, ids, "home")["team"]["id"] == "22"  # No Play / safety
    assert _trailing_end({**play, "_recovered_by": "away"}, ids, "home")["team"]["id"] == "22"  # the offense's own


@pytest.mark.parametrize(
    "name, espn_id, home, away, espn",
    [
        # "PENALTY on ATL-..., 10 yards, accepted" beside a declined foul
        ("fox_nfl_401772882.json", "401772882", "1", "29", {1: (6, 44), 29: (8, 49)}),
        # "15 yards, offset" on both teams
        ("fox_nfl_401671688.json", "401671688", "12", "27", {12: (3, 30), 27: (6, 50)}),
    ],
)
def test_fox_penalties_count_as_in_espns_box(name, espn_id, home, away, espn):
    from sportsdataverse.cfb.cfb_situational_stats import create_situational_stats
    from sportsdataverse.nfl import NFLPlayProcess

    proc = NFLPlayProcess(gameId=int(espn_id), join_participants=False)
    proc.espn_nfl_pbp(summary=_adapted(name, espn_id, home, away)[0])
    box = proc.run_processing_pipeline()["advBoxScore"]["team"]
    assert {r["pos_team"]: (r["penalties"], r["penalty_yards"]) for r in box} == espn
    teams = create_situational_stats(proc.plays_frame, home, away)["teams"]
    assert {int(t): s["penalties_situational"]["accepted"] for t, s in teams.items()} == {
        t: n for t, (n, _) in espn.items()
    }
