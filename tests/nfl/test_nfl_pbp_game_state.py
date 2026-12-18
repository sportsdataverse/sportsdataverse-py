"""Game-state columns ``NFLPlayProcess`` derives on real ESPN data: timeouts,
roof, field position, clock, and the pipeline's re-run / input contract.

Fixture: ``tests/nfl/fixtures/summary_401872922.json`` (CLE @ JAX, 2026 REG week
1), processed offline through ``espn_nfl_pbp(summary=...)``.
"""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.nfl import NFLPlayProcess

FIX = Path(__file__).parent / "fixtures" / "summary_401872922.json"
GAME_ID = 401872922
JAX, CLE = 30, 5  # home, away


@pytest.fixture(scope="module")
def summary() -> dict:
    return json.loads(FIX.read_text())


def _recorded_run(summary: dict, game_id: int = GAME_ID):
    """Run the pipeline offline, recording the frames/matrices handed to the models."""
    import sportsdataverse.nfl.nfl_fourth_down as fd
    import sportsdataverse.nfl.nfl_pbp as mod

    seen: dict = {"fourth": [], "two_pt": [], "xpass": [], "matrices": []}

    def record(key, fn):
        def wrapper(df, *a, **k):
            seen[key].append(df)
            return fn(df, *a, **k)

        return wrapper

    real_dmatrix = mod.DMatrix

    def dmatrix(data, *a, **k):
        seen["matrices"].append((list(k.get("feature_names") or []), np.asarray(data)))
        return real_dmatrix(data, *a, **k)

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(fd, "get_4th_down_probs", record("fourth", fd.get_4th_down_probs))
        mp.setattr(fd, "get_2pt_probs", record("two_pt", fd.get_2pt_probs))
        mp.setattr(mod, "calculate_xpass", record("xpass", mod.calculate_xpass))
        mp.setattr(mod, "DMatrix", dmatrix)
        proc = NFLPlayProcess(gameId=game_id)
        proc.espn_nfl_pbp(summary=summary)
        out = proc.run_processing_pipeline()
    return proc, out, seen


@pytest.fixture(scope="module")
def run(summary):
    return _recorded_run(summary)


@pytest.fixture(scope="module")
def frame(run) -> pl.DataFrame:
    return run[0].plays_frame


def _row(frame: pl.DataFrame, play_id: int) -> dict:
    return frame.filter(pl.col("id") == play_id).row(0, named=True)


# ---------------------------------------------------------------------------
# N1 -- timeouts are charged from the team token ESPN writes, league codes included
# ---------------------------------------------------------------------------

_HOME = ("JAX", "Jacksonville", "Jaguars", "Jacksonville")
_AWAY = ("CLE", "Cleveland", "Browns", "Cleveland")


@pytest.mark.parametrize(
    ("text", "home", "away", "side"),
    [
        # 2008+ shape; the league code differs from ESPN's abbreviation for CLE/BAL/HOU/ARI/WSH/LAR/STL
        ("Timeout #1 by CLV at 04:52.", _HOME, _AWAY, "away"),
        ("Timeout #2 by JAX at 01:45.", _HOME, _AWAY, "home"),
        (
            "Timeout #1 by BLT at 00:24.",
            ("LAC", "Los Angeles", "Chargers", "Los Angeles"),
            ("BAL", "Baltimore", "Ravens", "Baltimore"),
            "away",
        ),
        (
            "Timeout #3 by LA at 00:12.",
            ("LAR", "Los Angeles", "Rams", "Los Angeles"),
            ("ARI", "Arizona", "Cardinals", "Arizona"),
            "home",
        ),
        (
            "Timeout #2 by BUF at 01:15. injury in last 2 minutes",
            ("NE", "New England", "Patriots", "New England"),
            ("BUF", "Buffalo", "Bills", "Buffalo"),
            "away",
        ),
        ("Timeout #2 NYJ", ("NYJ", "New York", "Jets", "New York"), ("NYG", "New York", "Giants", "New York"), "home"),
        # 2002-2007 shape: a location, the abbreviation, or ESPN's nickname
        (
            "Atlanta timeout; 02:42 remaining 2nd quarter",
            ("GB", "Green Bay", "Packers", "Green Bay"),
            ("ATL", "Atlanta", "Falcons", "Atlanta"),
            "away",
        ),
        (
            "SF timeout; 02:21 remaining 2nd quarter",
            ("SF", "San Francisco", "49ers", "San Francisco"),
            ("SEA", "Seattle", "Seahawks", "Seattle"),
            "home",
        ),
        (
            "Indy timeout; 10:49 remaining 2nd quarter",
            ("IND", "Indianapolis", "Colts", "Indianapolis"),
            ("TEN", "Tennessee", "Titans", "Tennessee"),
            "home",
        ),
        (
            "Philly timeout; 03:30 remaining 4th quarter",
            ("STL", "St. Louis", "Rams", "St. Louis"),
            ("PHI", "Philadelphia", "Eagles", "Philadelphia"),
            "away",
        ),
        (
            "Timeout DENVER BRONCOS, clock 9:52.",
            ("DEN", "Denver", "Broncos", "Denver"),
            ("HOU", "Houston", "Texans", "Houston"),
            "home",
        ),
        # the whole-text substring match charged these to the wrong side (LV in CLV, LA in Cleveland)
        ("Timeout #1 by CLV at 04:52.", ("LV", "Las Vegas", "Raiders", "Las Vegas"), _AWAY, "away"),
        (
            "Cleveland timeout; 01:46 remaining 2nd quarter",
            _AWAY,
            ("LAR", "Los Angeles", "Rams", "Los Angeles"),
            "home",
        ),
        # unattributable rows charge nobody
        ("TimeOut", _HOME, _AWAY, None),
        ("Timeout NFC, clock 12:00", _HOME, _AWAY, None),
        ("", _HOME, _AWAY, None),
        (None, _HOME, _AWAY, None),
    ],
)
def test_timeout_side_parses_the_team_token(text, home, away, side):
    from sportsdataverse.nfl.nfl_pbp import _nfl_timeout_side

    assert _nfl_timeout_side(text, home, away) == side


def test_legacy_code_timeouts_are_charged_on_the_fixture(frame):
    # ESPN writes "Timeout #N by CLV": all three CLE timeouts, none for JAX
    t = frame.filter(pl.col("type.text") == "Timeout").sort("id")
    assert t["text"].to_list() == [
        "Timeout #1 by CLV at 04:52.",
        "Timeout #2 by CLV at 01:45.",
        "Timeout #1 by CLV at 00:50.",
    ]
    assert t["awayTimeoutCalled"].to_list() == [True, True, True]
    assert t["homeTimeoutCalled"].to_list() == [False, False, False]
    assert _row(frame, 4018729221632)["end.awayTeamTimeouts"] == 2
    assert _row(frame, 4018729221802)["end.awayTeamTimeouts"] == 1
    # CLE is on defense for JAX's punt right after its second timeout
    punt = _row(frame, 4018729221815)
    assert (punt["start.posTeamTimeouts"], punt["start.defPosTeamTimeouts"]) == (3, 1)
    assert frame["end.homeTeamTimeouts"].unique().to_list() == [3]


# ---------------------------------------------------------------------------
# N2 -- each team's timeouts reset to 3 at the start of the second half
# ---------------------------------------------------------------------------


def test_timeouts_reset_at_the_start_of_the_second_half(frame):
    f = frame.sort("game_play_number")
    first_h2 = f.filter(pl.col("period") == 3).row(0, named=True)
    last_h1 = f.filter(pl.col("period") == 2).row(-1, named=True)
    assert last_h1["end.awayTeamTimeouts"] == 1
    assert (first_h2["start.homeTeamTimeouts"], first_h2["start.awayTeamTimeouts"]) == (3, 3)
    assert (first_h2["start.posTeamTimeouts"], first_h2["start.defPosTeamTimeouts"]) == (3, 3)
    assert f.filter(pl.col("period") >= 3)["start.awayTeamTimeouts"].min() == 2


# ---------------------------------------------------------------------------
# N7 -- the nflverse-shape decision views carry nflverse's spread_line sign
# ---------------------------------------------------------------------------


def test_decision_views_carry_home_favoured_positive_spread_line(run):
    # DraftKings: JAX (home) -8.5. nflverse spread_line is positive when the home
    # team is favored (the convention the nfl4th models were trained on).
    _, out, seen = run
    assert np.ravel(out["homeTeamSpread"]).tolist() == [8.5]
    assert seen["fourth"] and seen["two_pt"]
    for key in ("fourth", "two_pt"):
        assert seen[key][0]["spread_line"].unique().to_list() == [8.5], key


# ---------------------------------------------------------------------------
# N3 -- one game-level roof reaches every model (EP, CP, xpass, 4th down, 2pt)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def dome_run(summary):
    import copy

    indoor = copy.deepcopy(summary)
    indoor["gameInfo"]["venue"]["indoor"] = True
    pristine = copy.deepcopy(indoor)
    return (*_recorded_run(indoor), indoor, pristine)


def _roof_seen(seen: dict) -> set:
    """Every roof value the models received: frame columns and one-hot matrix rows."""
    roofs = set()
    for key in ("fourth", "two_pt", "xpass"):
        for view in seen[key]:
            roofs |= set(view["roof"].to_list())
    names = {(1, 0, 0): "retractable", (0, 1, 0): "dome", (0, 0, 1): "outdoors"}
    for features, x in seen["matrices"]:
        if "dome" in features:
            cols = x[:, [features.index(c) for c in ("retractable", "dome", "outdoors")]]
            roofs |= {names.get(tuple(int(v) for v in row), str(row)) for row in cols}
    return roofs


def test_roof_defaults_to_outdoors_for_every_model(run, frame):
    # ESPN's summary venue carries no roof field: the documented default applies everywhere
    _, _, seen = run
    assert "indoor" not in run[1]["gameInfo"]["venue"]
    assert frame["roof"].unique().to_list() == ["outdoors"]
    assert seen["xpass"] and seen["matrices"]
    assert _roof_seen(seen) == {"outdoors"}


def test_indoor_venue_is_a_dome_for_every_model(dome_run, frame):
    proc, _, seen, _, _ = dome_run
    assert proc.plays_frame["roof"].unique().to_list() == ["dome"]
    assert _roof_seen(seen) == {"dome"}
    ep = frame.select("id", "EP_start").join(proc.plays_frame.select("id", "EP_start"), on="id", suffix="_dome")
    assert (ep["EP_start"] - ep["EP_start_dome"]).abs().max() > 0.01


# ---------------------------------------------------------------------------
# N4 -- a second run returns the processed result; the caller's summary is untouched
# ---------------------------------------------------------------------------


def test_rerun_returns_the_result_and_the_supplied_summary_is_not_mutated(dome_run):
    proc, out, _, passed, pristine = dome_run
    assert passed == pristine
    again = proc.run_processing_pipeline()
    assert again is out


def test_rerun_after_a_corrupt_short_circuit_returns_the_same_payload(summary):
    import copy

    pregame = copy.deepcopy(summary)
    pregame["drives"] = {}
    proc = NFLPlayProcess(gameId=GAME_ID)
    proc.espn_nfl_pbp(summary=pregame)
    first = proc.run_processing_pipeline()
    assert first is not None and first["plays"] == []
    assert proc.run_processing_pipeline() is first


# ---------------------------------------------------------------------------
# N5 -- the duplicate filter drops true duplicates only, never a distinct snap
# ---------------------------------------------------------------------------

# BUF @ ARI, 2020 week 10: nfl-raw ``nfl/espn/raw/2020/401220341.json.gz`` trimmed to the
# keys the processor reads (header, drives, boxscore, gameInfo, pickcenter).
BUF_ARI = Path(__file__).parent / "fixtures" / "summary_401220341_trimmed.json.gz"


@pytest.fixture(scope="module")
def buf_ari() -> dict:
    import gzip

    with gzip.open(BUF_ARI, "rt", encoding="utf-8") as fh:
        return json.load(fh)


@pytest.fixture(scope="module")
def buf_ari_run(buf_ari):
    return _recorded_run(buf_ari, 401220341)


@pytest.fixture(scope="module")
def buf_ari_frame(buf_ari_run) -> pl.DataFrame:
    return buf_ari_run[0].plays_frame


def test_distinct_snaps_sharing_the_next_rows_start_state_are_kept(buf_ari, buf_ari_frame):
    # Each of these shares its start (team, down, yards to go, distance) with the
    # next row but is a different play; the whole-column text test dropped both.
    kept = set(buf_ari_frame["id"].to_list())
    assert 4012203414669 in kept  # Diggs 21-yd TD, followed by a BUF timeout at the same spot
    assert 4012203413279 in kept  # Allen 21-yd completion wiped by a penalty, down replayed
    raw_ids = {int(p["id"]) for d in buf_ari["drives"]["previous"] for p in d["plays"]}
    admin = {"End Period", "End of Half", "End of Game", "Coin Toss"}
    snaps = {int(p["id"]) for d in buf_ari["drives"]["previous"] for p in d["plays"] if p["type"]["text"] not in admin}
    assert snaps <= kept <= raw_ids


def test_a_repeated_current_drive_is_still_deduplicated(buf_ari, buf_ari_frame):
    import copy

    # a live feed repeats the drive in progress under drives.current, its text
    # sometimes already revised (tacklers added): same ids, the fresher copy kept
    live = copy.deepcopy(buf_ari)
    current = copy.deepcopy(live["drives"]["previous"][-1])
    for play in current["plays"]:
        play["text"] += " (revised)"
    live["drives"]["current"] = current
    proc = NFLPlayProcess(gameId=401220341)
    proc.espn_nfl_pbp(summary=live)
    proc.run_processing_pipeline()
    f = proc.plays_frame
    assert f["id"].to_list() == buf_ari_frame["id"].to_list()
    last_drive = {int(p["id"]) for p in current["plays"]} & set(f["id"].to_list())
    assert last_drive and f.filter(pl.col("id").is_in(last_drive))["text"].str.ends_with("(revised)").all()


# ---------------------------------------------------------------------------
# N6 -- punts and incompletions start from their real line of scrimmage
# ---------------------------------------------------------------------------


def _los_from_possession_text(summary: dict, types: set) -> dict:
    """``{play id: yards to the end zone}`` from ESPN's own ``start.possessionText`` ("JAX 22")."""
    from sportsdataverse.nfl.nfl_pbp import _nfl_side_of_abbrev

    teams = {c["homeAway"]: c["team"] for c in summary["header"]["competitions"][0]["competitors"]}
    out = {}
    for drive in summary["drives"]["previous"]:
        for play in drive["plays"]:
            start = play["start"]
            text = start.get("possessionText") or ""
            if play["type"]["text"] not in types:
                continue
            if text == "50":
                out[int(play["id"])] = 50
                continue
            code, yard = text.split(" ")
            offense = "home" if start["team"]["id"] == teams["home"]["id"] else "away"
            own = _nfl_side_of_abbrev(code, teams["home"]["abbreviation"], teams["away"]["abbreviation"]) == offense
            out[int(play["id"])] = 100 - int(yard) if own else int(yard)
    return out


def test_home_punts_start_from_the_punt_spot(summary, frame):
    # ESPN writes both JAX (home) punts with start.yardsToEndzone == yardLine (22, 39)
    los = _los_from_possession_text(summary, {"Punt"})
    assert (los[4018729221815], los[4018729223421]) == (78, 61)
    got = dict(frame.filter(pl.col("type.text") == "Punt").select("id", "start.yardsToEndzone").iter_rows())
    assert got == los


def test_incompletions_start_from_the_snap_spot(buf_ari, buf_ari_frame):
    # 2020: six of BUF@ARI's incompletions carry a stale start.yardsToEndzone
    los = _los_from_possession_text(buf_ari, {"Pass Incompletion"})
    raw = {
        int(p["id"]): p["start"]["yardsToEndzone"]
        for d in buf_ari["drives"]["previous"]
        for p in d["plays"]
        if int(p["id"]) in los
    }
    assert sum(raw[k] != v for k, v in los.items()) == 6
    f = buf_ari_frame.filter(pl.col("id").is_in(list(los)))
    assert dict(f.select("id", "start.yardsToEndzone").iter_rows()) == los


# ---------------------------------------------------------------------------
# N8 -- a play ends at the next snap's clock, and at 0 when its half runs out
# ---------------------------------------------------------------------------


def test_end_clock_is_the_next_snap(frame):
    f = frame.sort("game_play_number")
    first = f.row(0, named=True)
    assert (first["start.TimeSecsRem"], first["end.TimeSecsRem"]) == (1800, 1792)  # 15:00 kickoff, 14:52 snap
    assert (f["end.TimeSecsRem"] <= f["start.TimeSecsRem"]).all()
    same_half = f.filter(pl.col("half") == pl.col("half").shift(-1))
    nxt = f.with_columns(pl.col("start.TimeSecsRem").shift(-1).alias("_next"))
    within = nxt.filter(pl.col("period") == pl.col("period").shift(-1))
    assert same_half.height > 100 and (within["end.TimeSecsRem"] == within["_next"]).all()
    last_h1 = f.filter(pl.col("half") == 1).row(-1, named=True)
    assert (last_h1["end.TimeSecsRem"], last_h1["end.adj_TimeSecsRem"]) == (0, 1800)


# ---------------------------------------------------------------------------
# N6b -- an incompletion ends where it started, unless a penalty is enforced
# ---------------------------------------------------------------------------

# PHI @ CAR, 2015 week 6: nfl-raw ``nfl/espn/raw/2015/400791567.json.gz`` trimmed like BUF_ARI.
PHI_CAR = Path(__file__).parent / "fixtures" / "summary_400791567_trimmed.json.gz"


@pytest.fixture(scope="module")
def phi_car_frame() -> pl.DataFrame:
    import gzip

    with gzip.open(PHI_CAR, "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    proc = NFLPlayProcess(gameId=400791567)
    proc.espn_nfl_pbp(summary=summary)
    proc.run_processing_pipeline()
    return proc.plays_frame


def test_incompletions_end_where_they_start_unless_a_penalty_is_enforced(phi_car_frame):
    from sportsdataverse.nfl.model_vars import clock_stoppage_vec

    f = phi_car_frame.filter(pl.col("type.text").is_in(clock_stoppage_vec) == False).sort("game_play_number")
    f = f.with_columns(
        pl.col("start.yardsToEndzone").shift(-1).alias("_next_start"),
        pl.col("start.pos_team.id").shift(-1).alias("_next_offense"),
        # a field goal's start is re-derived from its kick distance (yds_fg - 17), not the snap
        pl.col("fg_attempt").shift(-1).alias("_next_fg"),
    )
    inc = {r["id"]: r for r in f.filter(pl.col("orig_play_type") == "Pass Incompletion").iter_rows(named=True)}
    # ESPN writes a stale end spot on each of these (55, 95, and the plain ones)
    declined = inc[4007915673113]  # "Penalty on CAR-E.Dickson, Offensive Holding, declined."
    assert (declined["start.yardsToEndzone"], declined["end.yardsToEndzone"]) == (46, 46)
    accepted = inc[
        4007915674123
    ]  # "PENALTY on CAR-L.Kuechly, Defensive Pass Interference, 10 yards, enforced at PHI 5 - No Play."
    assert (accepted["start.yardsToEndzone"], accepted["end.yardsToEndzone"]) == (95, 85)
    # a 4th-down incompletion hands the ball over: the spot flips to the other team's frame
    turnover = inc[4007915674280]  # "(2:00) (Shotgun) S.Bradford pass incomplete short left to M.Austin."
    assert turnover["start.down"] == 4
    assert (turnover["start.yardsToEndzone"], turnover["end.yardsToEndzone"]) == (84, 16)
    followed = [
        r
        for r in inc.values()
        if r["_next_offense"] == r["start.pos_team.id"] and r["end_of_half"] is False and r["_next_fg"] is False
    ]
    assert len(followed) > 20
    assert [r["id"] for r in followed if r["end.yardsToEndzone"] != r["_next_start"]] == []


# ---------------------------------------------------------------------------
# N9 -- the opening kicker receives the second-half kickoff (nflverse receive_2h_ko)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("which", "kicker", "home_opening_kickoff"),
    [
        ("run", JAX, 0),  # "C.Little kicks 62 yards from JAX 35": the home team kicks off
        ("buf_ari_run", 2, 1),  # "T.Bass kicks 62 yards from BUF 35": the away team kicks off
    ],
)
def test_second_half_receiver_is_the_opening_kicker(request, which, kicker, home_opening_kickoff):
    proc, _, seen = request.getfixturevalue(which)
    f = proc.plays_frame
    assert f["firstHalfKickoffTeamId"].unique().to_list() == [kicker]
    # nflverse: receive_2h_ko = 1 iff qtr <= 2 and posteam kicked the opening kickoff
    for side in ("start", "end"):
        expected = (pl.col("period") <= 2) & (pl.col(f"{side}.pos_team.id") == kicker)
        got = f.select((pl.col(f"{side}.pos_team_receives_2H_kickoff") == expected).all()).item()
        assert got, side
    assert f.filter(pl.col("period") <= 2)["start.pos_team_receives_2H_kickoff"].any()
    for key in ("fourth", "two_pt"):
        assert seen[key] and seen[key][0]["home_opening_kickoff"].unique().to_list() == [home_opening_kickoff], key


# ---------------------------------------------------------------------------
# N10 -- overtime starts a fresh pool of three timeouts (nflverse convention)
# ---------------------------------------------------------------------------

# DEN @ CIN, 2024 week 17: nfl-raw ``nfl/espn/raw/2024/401671835.json.gz`` trimmed like BUF_ARI.
DEN_CIN = Path(__file__).parent / "fixtures" / "summary_401671835_trimmed.json.gz"
CIN, DEN = 4, 7  # home, away


@pytest.fixture(scope="module")
def den_cin_run():
    import gzip

    with gzip.open(DEN_CIN, "rt", encoding="utf-8") as fh:
        return _recorded_run(json.load(fh), 401671835)


def test_overtime_starts_a_fresh_pool_of_three_timeouts(den_cin_run):
    # CIN spent all three second-half timeouts and DEN two; in overtime each then
    # calls two. nflverse (and nfl-data's native build) restart overtime at 3 each.
    proc, out, _ = den_cin_run
    f = proc.plays_frame.sort("game_play_number")
    last_q4 = f.filter(pl.col("period") == 4).row(-1, named=True)
    assert (last_q4["end.homeTeamTimeouts"], last_q4["end.awayTeamTimeouts"]) == (0, 1)
    ot = f.filter(pl.col("period") == 5)
    first_ot = ot.row(0, named=True)
    assert (first_ot["start.homeTeamTimeouts"], first_ot["start.awayTeamTimeouts"]) == (3, 3)
    assert (first_ot["start.posTeamTimeouts"], first_ot["start.defPosTeamTimeouts"]) == (3, 3)
    assert (ot["end.homeTeamTimeouts"].min(), ot["end.awayTeamTimeouts"].min()) == (1, 1)
    assert [len(out["timeouts"][team]["OT"]) for team in (CIN, DEN)] == [2, 2]
    assert f.select(pl.col("^(start|end)\\.(home|away)TeamTimeouts$").min()).min_horizontal().item() >= 0


def test_overtime_fourth_downs_carry_nflverses_possession_number(den_cin_run):
    # The overtime model values an overtime fourth down by its possession number, which the ESPN path derives
    # from the whole game's drives. DEN @ CIN's three overtime punts are possessions 1, 2 and 4 in nflverse
    # (2024_17_DEN_CIN, tests/nfl/fixtures/overtime_fourth_downs.parquet, fixed_drive), with the clock and spot.
    _, _, seen = den_cin_run
    view = seen["fourth"][0]
    view = view if isinstance(view, pl.DataFrame) else pl.from_pandas(view)
    ot = view.filter(pl.col("qtr") > 4).sort("quarter_seconds_remaining", descending=True)
    assert ot.select("quarter_seconds_remaining", "yardline_100", "ot_possession", "season_type").rows() == [
        (411.0, 57.0, 1.0, "REG"),
        (316.0, 86.0, 2.0, "REG"),
        (149.0, 75.0, 4.0, "REG"),
    ]


# ---------------------------------------------------------------------------
# N11 -- 4th-down decisions are scored on snaps only, never on clock-stoppage rows
# ---------------------------------------------------------------------------


def test_fourth_down_decisions_skip_clock_stoppage_rows(run, frame):
    from sportsdataverse.nfl.model_vars import clock_stoppage_vec

    _, _, seen = run
    scored = set(seen["fourth"][0]["play_id"].to_list())
    fourth = frame.filter(pl.col("start.down") == 4)
    stoppages = fourth.filter(pl.col("type.text").is_in(clock_stoppage_vec))
    # "Timeout #2 by CLV at 01:45." carries JAX's 4th down but is not a decision
    assert 4018729221802 in stoppages["id"].to_list()
    assert scored == set(fourth.filter(pl.col("type.text").is_in(clock_stoppage_vec) == False)["id"].to_list())
    assert stoppages["fourth_down_recommendation"].null_count() == stoppages.height
    assert stoppages["go_boost"].null_count() == stoppages.height


# ---------------------------------------------------------------------------
# N12 -- roof one-hots follow the trainer of the bundled models, on both paths
# ---------------------------------------------------------------------------

_CP_ONE_HOTS = {  # (retractable, dome, outdoors): CP / xYAC, nfl-data make_model_mutations before the EP refit
    "dome": (0, 1, 0),
    "closed": (0, 1, 0),
    "outdoors": (0, 0, 1),
    "open": (0, 0, 1),
}
_EP_ONE_HOTS = {  # EP: nflfastR's model_roof, which nfl-data trains EP on (nfl-data#84)
    "dome": (0, 1, 0),
    "closed": (1, 0, 0),
    "outdoors": (0, 0, 1),
    "open": (1, 0, 0),
}


def test_nflverse_roof_one_hots_follow_the_models_trainer():
    from sportsdataverse.nfl.ep_wp import _make_cp_mutations, _make_model_mutations

    # real nflverse 2023 pass rows (tests/fixtures/nfl_ep_wp): all four roof values
    rows = pl.read_parquet(Path(__file__).resolve().parents[1] / "fixtures" / "nfl_ep_wp" / "pass_rows_2023.parquet")
    assert set(rows["roof"].unique().to_list()) == set(_CP_ONE_HOTS)
    for mutate, hots in ((_make_model_mutations, _EP_ONE_HOTS), (_make_cp_mutations, _CP_ONE_HOTS)):
        got = mutate(rows).select("roof", "retractable", "dome", "outdoors").unique().rows()
        assert {r[0]: tuple(r[1:]) for r in got} == hots, mutate.__name__
        # a frame without a roof takes the documented default, a trained state
        assert mutate(rows.drop("roof")).select("retractable", "dome", "outdoors").unique().rows() == [(0, 0, 1)]
    # a null roof is nflfastR's NA to EP (retractable) and the default to CP
    nulls = rows.with_columns(pl.lit(None, dtype=pl.Utf8).alias("roof"))
    assert _make_model_mutations(nulls).select("retractable", "dome", "outdoors").unique().rows() == [(1, 0, 0)]
    assert _make_cp_mutations(nulls).select("retractable", "dome", "outdoors").unique().rows() == [(0, 0, 1)]


def test_espn_feature_builders_read_the_roof_column(frame):
    from sportsdataverse.nfl.ep_wp import (
        CP_FEATURES,
        EP_FEATURES,
        XYAC_FEATURES,
        _espn_cp_features,
        _espn_ep_features,
        _espn_xyac_features,
    )

    rows = frame.head(25)
    builders = (
        (_espn_ep_features, EP_FEATURES, _EP_ONE_HOTS),
        (_espn_cp_features, CP_FEATURES, _CP_ONE_HOTS),
        (_espn_xyac_features, XYAC_FEATURES, _CP_ONE_HOTS),
    )
    for build, feats, hots in builders:
        cases = [(rows.with_columns(pl.lit(r).alias("roof")), hot) for r, hot in hots.items()]
        cases.append((rows.drop("roof"), (0, 0, 1)))
        for f, hot in cases:
            x = build(f)[:, [feats.index(c) for c in ("retractable", "dome", "outdoors")]]
            assert {tuple(int(v) for v in r) for r in x} == {hot}, (build.__name__, hot)


def test_espn_venue_id_sets_the_roof():
    from sportsdataverse.nfl.nfl_pbp import _nfl_roof

    assert _nfl_roof({"venue": {"id": "3493", "fullName": "Caesars Superdome"}}) == "dome"
    assert _nfl_roof({"venue": {"id": 3891, "fullName": "NRG Stadium"}}) == "closed"  # int id, retractable roof
    assert _nfl_roof({"venue": {"id": "3712", "fullName": "EverBank Stadium"}}) == "outdoors"
    assert _nfl_roof({"venue": {"id": "3493", "indoor": False}}) == "outdoors"  # an adapter's flag wins
    assert _nfl_roof({}) == _nfl_roof(None) == "outdoors"


def test_shield_venue_uuid_sets_the_roof():
    """Shield keys venues by uuid; the tables resolve them before the neutral-site and home-team rules."""
    from sportsdataverse.nfl.nfl_pbp import _nfl_roof

    nrg = {"venue": {"id": "00083698-a263-8c18-f063-4dc45196bfef", "fullName": "Reliant Stadium"}}
    wembley = {"venue": {"id": "00085525-dc80-0059-df54-7c8d69e9fcfd", "fullName": "Wembley Stadium"}}
    ford = {"venue": {"id": "00082026-23fe-63b7-7d18-43cec01cfcfb", "fullName": "Ford Field"}}
    assert _nfl_roof(nrg, "NE", 2016, True) == "closed"  # Super Bowl LI: neutral, retractable roof
    assert _nfl_roof(wembley, "ATL", 2014, False) == "outdoors"  # Shield said not neutral; ATL plays in a dome
    assert _nfl_roof(ford, "PIT", 2005, True) == "dome"  # Super Bowl XL: neutral, under a dome


def test_missing_or_unknown_venue_takes_the_home_teams_roof():
    from sportsdataverse.nfl.nfl_pbp import _nfl_roof

    assert _nfl_roof({}, "IND", 2004) == "dome"  # pre-2006: ESPN ships no venue id
    assert _nfl_roof({}, "IND", 2008) == "closed"  # Lucas Oil, retractable
    assert _nfl_roof({"venue": {"id": "99999"}}, "DET", "2030") == "dome"  # a venue id ESPN has not used yet
    assert _nfl_roof({}, "WSH", 2004) == _nfl_roof({}, "LAR", 2018) == "outdoors"  # ESPN codes fold to nflverse's
    assert _nfl_roof({}, "LAR", 2021) == _nfl_roof({}, "STL", 2004) == "dome"
    assert _nfl_roof({}, "MIN", 2014) == "outdoors"  # TCF Bank, between the two domes
    assert _nfl_roof({}, "NO", 2004, True) == "outdoors"  # a neutral site is not the home stadium
    assert _nfl_roof({"venue": {"id": "3953"}}, "MIN", 2010) == "outdoors"  # a known outdoor venue wins
    assert _nfl_roof({}, "IND", None) == "outdoors"


def test_pre_2006_dome_game_scores_as_a_dome():
    """2004 GB @ IND at the RCA Dome: no venue id in ESPN's summary; nflverse roof ``dome``."""
    import gzip

    import sportsdataverse.nfl.nfl_fourth_down as nfl_fourth_down

    path = Path(__file__).parent / "fixtures" / "roof" / "summary_240926011_trimmed.json.gz"
    with gzip.open(path, "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    assert "id" not in (summary.get("gameInfo") or {}).get("venue", {})
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(nfl_fourth_down, "_try_load", lambda name: None)
        proc = NFLPlayProcess(gameId=240926011)
        proc.espn_nfl_pbp(summary=summary)
        proc.run_processing_pipeline()
    assert proc.roof == "dome"
    assert proc.plays_frame["roof"].unique().to_list() == ["dome"]


# ---------------------------------------------------------------------------
# N13 -- cleaning and processing pipelines can share one instance, in either order
# ---------------------------------------------------------------------------


def test_cleaning_and_processing_pipelines_share_one_instance(summary, frame):
    cols = ["id", "type.text", "start.yardsToEndzone", "start.posTeamTimeouts", "EPA", "wp_before"]
    ref = NFLPlayProcess(gameId=GAME_ID)
    ref.espn_nfl_pbp(summary=summary)
    ref_ids = [p["id"] for p in ref.run_cleaning_pipeline()["plays"]]

    import copy

    proc = NFLPlayProcess(gameId=GAME_ID)
    payload = proc.espn_nfl_pbp(summary=summary)
    pristine = copy.deepcopy(payload)
    cleaned = proc.run_cleaning_pipeline()
    processed = proc.run_processing_pipeline()
    # both runs built from a copy: the attached payload is untouched
    assert set(payload) == set(pristine) and payload["header"] == pristine["header"]
    assert "advBoxScore" not in cleaned and "advBoxScore" in processed
    assert [p["id"] for p in cleaned["plays"]] == ref_ids
    assert proc.plays_frame.select(cols).equals(frame.select(cols))
    # a repeat call returns that pipeline's own result, not the other one's
    assert proc.run_cleaning_pipeline() is cleaned
    assert proc.run_processing_pipeline() is processed

    other = NFLPlayProcess(gameId=GAME_ID)
    other.espn_nfl_pbp(summary=summary)
    other.run_processing_pipeline()
    assert [p["id"] for p in other.run_cleaning_pipeline()["plays"]] == ref_ids


# ---------------------------------------------------------------------------
# N14 -- nfl_pbp_json() returns the attached payload instead of the json module
# ---------------------------------------------------------------------------


def test_nfl_pbp_json_returns_the_attached_payload(summary):
    proc = NFLPlayProcess(gameId=GAME_ID)
    assert proc.nfl_pbp_json() is None
    payload = proc.espn_nfl_pbp(summary=summary)
    assert proc.nfl_pbp_json() is payload
    assert proc.json is payload and isinstance(proc.json, dict) and "drives" in proc.json


def test_espn_overtime_drives_are_numbered_in_the_order_they_appear(den_cin_run):
    # The overtime possession number counts drives; the ESPN frame numbers each drive id by its first play.
    from sportsdataverse.nfl.nfl_pbp import _espn_ot_possession_frame

    proc, _, _ = den_cin_run
    f = proc.plays_frame
    fr = _espn_ot_possession_frame(f, 401671835).with_row_index("i")
    numbered = fr.filter(pl.col("drive").is_not_null())
    assert numbered["drive"].n_unique() == f["drive.id"].drop_nulls().n_unique() > 20
    first = numbered.group_by("drive").agg(pl.col("i").min()).sort("drive")["i"]
    assert first.is_sorted() and first.n_unique() == first.len()
