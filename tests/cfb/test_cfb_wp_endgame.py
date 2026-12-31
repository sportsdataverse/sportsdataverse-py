"""End of regulation and overtime: the regulation WP boosters never saw a game that went to OT.

Real games -- trimmed ESPN summaries copied from ``cfbfastR-cfb-raw/cfb/json/raw/{game_id}.json``
and reduced to ``boxscore``, ``drives``, ``gameInfo``, ``header``, ``pickcenter`` and
``scoringPlays`` -- with the published line injected, so nothing touches the network:

* ``401754554`` Virginia @ Louisville, 2025 (OT). Louisville's tying 50-yard field goal, 1:08 left.
* ``401754623`` Clemson @ Georgia Tech, 2025. Georgia Tech's 55-yard walk-off field goal at 0:00, tied.
* ``401762856`` Kent State @ Akron, 2025 (OT). Akron, tied, 4th and 15 at midfield with 0:05 left.
* ``401754585`` California @ Louisville, 2025 (OT). Louisville, tied, 4th and 12 at 0:01; in overtime
  Cal, down 3, scores the winning touchdown on 4th and 3 from the 3.
* ``401761656`` Marshall @ Appalachian State, 2025. App State, up 2, 4th and 34 at its own 15 with 0:02
  left: the sack ended the game.
* ``401761665`` UL Monroe @ Louisiana, 2025 (OT). ULM, first, is intercepted; Louisiana, second and still
  tied, kicks a 19-yard field goal on fourth down to win.
* ``401762461`` North Texas @ Western Michigan, 2025 (OT). The period opens with a row ESPN files as
  "Timeout Western Michigan" under North Texas; Western Michigan has the first possession.
* ``401777353`` Indiana vs Ohio State, 2025 Big Ten Championship. Ohio State, down 3, 4th and 1 at the
  Indiana 10 with 2:48 left: the bot said go.

The published values these tests replace are quoted in each test.
"""

from __future__ import annotations

import gzip
import json
from functools import lru_cache
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess
from sportsdataverse.cfb.cfb_wp_overtime import tie_value

FIX = Path(__file__).parent / "fixtures"
#: cfbfastR-cfb-data play_by_play_2025: homeTeamSpread (sign = home favored), overUnder
ODDS = {
    401754554: (6.5, 60.0),
    401754623: (-3.0, 51.0),
    401762856: (7.5, 49.5),
    401754585: (18.5, 49.0),
    401777353: (3.5, 45.75),
    401761656: (-4.0, 56.5),
    401761665: (11.0, 47.5),
    401762461: (-12.25, 56.25),
    401677087: (-1.5, 66.5),  # play_by_play_2024 (South Florida @ San Jose State, Hawaii Bowl)
}


@lru_cache(maxsize=None)
def _plays(game_id: int) -> pl.DataFrame:
    with gzip.open(FIX / f"summary_{game_id}_trimmed.json.gz", "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    spread, total = ODDS[game_id]
    proc = CFBPlayProcess(
        gameId=game_id,
        join_participants=False,
        odds_override={
            "gameSpread": abs(spread),
            "overUnder": total,
            "homeFavorite": spread > 0,
            "gameSpreadAvailable": True,
        },
    )
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline()
    return proc.plays_frame.sort("game_play_number")


def _row(game_id: int, text: str) -> dict:
    hit = _plays(game_id).filter(pl.col("text").str.contains(text, literal=True))
    assert hit.height == 1, (game_id, text, hit.height)
    return hit.row(0, named=True)


def test_a_made_field_goal_hands_its_wp_to_the_kickoff():
    # Louisville ties it 24-24 at 1:08 and kicks off. Published: WP 32.0% -> 62.9%, WPA +30.9%
    # -- the kicker scored as a team WITH the ball, tied, 73 seconds left. The kickoff's own
    # board gives Louisville 35.4%.
    plays = _plays(401754554)
    kick = _row(401754554, "Cooper Ranvier 50 yd FG GOOD")
    nxt = plays.filter(pl.col("game_play_number") > kick["game_play_number"]).row(0, named=True)
    assert nxt["type.text"] == "Kickoff"
    assert abs(kick["home_wp_after"] - nxt["home_wp_before"]) < 0.01
    assert 0.0 < kick["wpa"] < 0.10


@pytest.mark.parametrize("game_id", sorted(ODDS))
def test_every_made_field_goal_before_a_kickoff_hands_over(game_id):
    plays = _plays(game_id).with_columns(
        next_type=pl.col("type.text").shift(-1), next_home_wp=pl.col("home_wp_before").shift(-1)
    )
    made = plays.filter((pl.col("type.text") == "Field Goal Good") & (pl.col("next_type") == "Kickoff"))
    gap = (made["home_wp_after"] - made["next_home_wp"]).abs()
    assert gap.max() is None or gap.max() < 0.01, made.select("game_play_number", "home_wp_after", "next_home_wp")


def test_a_walk_off_field_goal_is_not_worse_than_a_punt():
    # Tied, 0:00, 4th and 2 at the Clemson 38. Published: punt 91.7%, go 57.0%, FG 43.8%, rec punt.
    # With no time left a punt is overtime, and a make wins.
    r = _row(401754623, "Aidan Birr 55 Yd Field Goal")
    assert abs(r["punt_wp"] - float(tie_value([r["start.pos_team_spread"]])[0])) < 0.02
    assert r["fg_wp"] > r["punt_wp"]
    assert r["fourth_down_recommendation"] != "punt"


@pytest.mark.parametrize(
    ("game_id", "text"),
    [
        (
            401762856,
            "B.Finley pass incomplete deep left thrown to KENT18",
        ),  # Akron, 0:05, 4th & 15; published punt 91.2%
        (401754585, "thrown to CAL30 QB hurried"),  # Louisville, 0:01, 4th & 12; published punt 92.8%
    ],
)
def test_a_punt_in_a_tie_with_no_time_left_is_overtime(game_id, text):
    r = _row(game_id, text)
    assert r["pos_score_diff_start"] == 0 and r["period"] == 4
    # the punt ends regulation: overtime, worth the tie value of the pregame line
    assert abs(r["punt_wp"] - float(tie_value([r["start.pos_team_spread"]])[0])) < 0.02


def test_a_leader_with_no_time_left_wins_whatever_the_fourth_down_call():
    # App State up 2, 0:02 left. Published: punt 93.5%, go 46.3% -- a failed go handed Marshall
    # the ball at the 15 "with time to score". The clock runs out on the play either way.
    r = _row(401761656, "J.Kohl sacked for loss of 10 yards to the APP05")
    assert r["pos_score_diff_start"] == 2 and r["period"] == 4
    assert r["go_wp"] > 0.99
    assert r["wp_fail"] > 0.99


@pytest.mark.parametrize("game_id", [401754554, 401762856, 401754585])
def test_the_first_snap_of_a_tied_overtime_is_near_a_coin_flip(game_id):
    # Published: 0.957, 0.935, 0.966 -- the booster read overtime as the last snap of a
    # regulation game somebody won. 2004-25 overtime first possessions won 46%.
    first = _plays(game_id).filter((pl.col("period") == 5) & (pl.col("start.down") == 1)).row(0, named=True)
    assert first["pos_score_diff_start"] == 0
    assert 0.3 < first["wp_before"] < 0.7


def test_overtime_fourth_down_counts_what_the_other_team_did():
    # Cal, second possession, down 3: 4th and 3 at the 3. Published: FG 85.2%, go 36.3%, rec FG.
    # A make only ties it and starts another overtime; a touchdown wins it. Cal scored.
    r = _row(401754585, "Jacob De Jesus 3 Yd pass from")
    assert r["period"] == 5 and r["pos_score_diff_start"] == -3
    assert r["fg_wp"] < 0.5
    assert r["go_wp"] > r["fg_wp"]
    assert r["fourth_down_recommendation"] == "go"
    # and the touchdown itself ends it: the winning score is worth the rest of the game
    assert r["wp_after"] > 0.99


def test_overtime_first_possession_field_goal_leaves_the_other_team_its_turn():
    # Louisville, first possession, tied: 4th and 2 at the 7. Published: FG 96.5%, go 95.9%.
    # A made kick puts Virginia on the field from the 25 knowing a field goal ties it and a
    # touchdown wins; 2004-25, the second team trailing by 3 won 65% of the time.
    r = _row(401754554, "Cooper Ranvier 24 yd FG GOOD")
    assert r["period"] == 5 and r["pos_score_diff_start"] == 0
    assert 0.3 < r["wp_before"] < 0.7
    assert r["fg_wp"] < 0.5
    assert r["go_wp"] < 0.6


def test_the_second_team_tied_in_overtime_needs_only_a_score():
    # Louisiana, second, still tied after ULM's interception. Any score wins, so its first snap is
    # worth ~0.9 and the chip-shot field goal is the call. Read as the FIRST possession (what the
    # margin alone implies) a make would leave ULM its turn and be worth ~0.35.
    plays = _plays(401761665)
    first_snap = _row(401761665, "W.Howard rush right for 20 yards gain to the ULM05")
    assert first_snap["pos_score_diff_start"] == 0 and first_snap["period"] == 5
    assert first_snap["wp_before"] > 0.8
    kick = _row(401761665, "T.Sterner field goal attempt from 19 yards GOOD")
    assert kick["start.down"] == 4 and kick["pos_score_diff_start"] == 0
    assert kick["fourth_down_recommendation"] == "field_goal"
    assert kick["fg_wp"] > 0.9
    assert plays.filter(pl.col("period") >= 5)["wp_before"].is_not_null().all()


def test_a_timeout_row_does_not_decide_who_had_the_ball_first():
    # The first overtime row is "Timeout Western Michigan", filed under North Texas. Western
    # Michigan has the first possession, tied: a coin flip, not the second team's ~0.9.
    r = _row(401762461, "Jalen Buckley run for a loss of 5 yards to the UNT 30")
    assert r["period"] == 5 and r["pos_score_diff_start"] == 0
    assert 0.3 < r["wp_before"] < 0.7


def test_an_overtime_touchdown_with_its_try_on_the_row_hands_over():
    # Since 2014 ESPN files the try on the touchdown row. Akron's first-snap touchdown and kick
    # (0 -> +7) ends its possession at +7; Kent State's first snap is the other side of it.
    plays = _plays(401762856)
    td = _row(401762856, "D.DeShields pass complete deep right to #13 A.Banks caught at AKRON02")
    nxt = plays.filter(pl.col("game_play_number") > td["game_play_number"]).row(0, named=True)
    assert td["end.pos_score_diff"] - td["pos_score_diff_start"] == 7
    assert nxt["start.pos_team.id"] != td["start.pos_team.id"]
    assert abs(td["wp_after"] - (1 - nxt["wp_before"])) < 0.005


def test_the_big_ten_championship_hook_keeps_its_call():
    # Ohio State, down 3, 4th and 1 at the Indiana 10, 2:48 left, on the captured line (3.5 / 45.75).
    # Published: go 55.91%, FG 39.87%, go_boost +16.04. A make ties it with 2:42 left, a state
    # that reaches overtime about a third of the time; the old booster, trained without those
    # games, gave Indiana the regulation-only edge of the team with the ball. The make branch
    # rises 41.8% -> 46.5%, go_boost to +10.0, and the call holds. Values pinned as observed
    # (re-pinned on the 2026-12-01 WP retrain: go 55.93%, FG 45.04%, go_boost +10.9). Ohio State still had its three
    # timeouts and Indiana two, as Fox numbers them; three television breaks had left them 1 and 0 (go_boost +10.5).
    # Counted right: go 54.30%, FG 42.79%, go_boost +11.5.
    r = _row(401777353, "J.Fielding field goal attempt from 27 yards")
    assert r["fourth_down_recommendation"] == "go"
    assert (r["start.homeTeamTimeouts"], r["start.awayTeamTimeouts"]) == (3, 2)
    assert abs(r["go_wp"] - 0.5430) < 0.005
    assert abs(r["fg_wp"] - 0.4279) < 0.005
    assert r["go_boost"] > 9.5


HOLDOUT = FIX / "wp_overtime"


def _base_wp_is_in_sample_on(seasons: tuple[int, int]) -> None:
    """The 2022-25 rows are a holdout for ``wp_ot_reach`` only (task 3.8, C-M11).

    Their ``wp_before`` comes from ``wp_spread``, fit on every season 2004-2025: the "before"
    numbers these tests beat are IN-SAMPLE for the base booster, so they flatter it. The cards
    say so; if a retrain ships a real holdout, this goes red and the tests must be re-read.
    """
    from sportsdataverse.cfb.model_cards import load_model_card

    ot = load_model_card("wp_ot_reach")
    assert ot["holdout_seasons"] == list(seasons) and ot["training_seasons"][1] < seasons[0]
    for model in ("wp_spread", "wp_naive"):
        card = load_model_card(model)
        assert card["in_sample"] is True, model
        lo, hi = card["training_seasons"]
        assert lo <= seasons[0] and seasons[1] <= hi, model


def _logloss(p, y):
    p = np.clip(np.asarray(p, dtype=float), 1e-6, 1 - 1e-6)
    return float(-np.mean(y * np.log(p) + (1 - y) * np.log(1 - p)))


def _brier(p, y):
    return float(np.mean((np.asarray(p, dtype=float) - y) ** 2))


def test_tied_late_holdout_rows_are_calibrated_through_the_runtime():
    _base_wp_is_in_sample_on((2022, 2025))
    # 2022-25 holdout (see fixtures/wp_overtime/README.md): Q4 scrimmage snaps, tied, two minutes
    # or less. The booster gave the team with the ball 0.771; it won 0.648.
    from sportsdataverse.cfb.cfb_wp_overtime import adjust_wp
    from sportsdataverse.cfb.model_vars import wp_final_names, wp_start_columns

    f = pl.read_parquet(HOLDOUT / "tied_last_2m_2022_2025.parquet")
    assert f.height >= 1300
    X = f.select([pl.col(src).alias(name) for src, name in zip(wp_start_columns, wp_final_names)])
    y = f["won"].cast(pl.Float64).to_numpy()
    before = f["wp_before"].to_numpy()
    after = adjust_wp(before, X)
    assert after.shape == before.shape and after.dtype == np.float64
    for i in (0, len(before) - 1):
        one = adjust_wp(before[i], X.slice(i, 1))
        assert one.shape == (1,) and one.dtype == np.float64
        np.testing.assert_allclose(one[0], after[i], rtol=1e-14)
    assert abs(after.mean() - y.mean()) < 0.01
    assert before.mean() - y.mean() > 0.10  # the fixture still shows the failure it guards
    assert _brier(after, y) < _brier(before, y) - 0.02


def test_overtime_scalars_preserve_shape_and_match_real_batches():
    from sportsdataverse.cfb.cfb_wp_overtime import ot_forced_two_point, ot_live_wp

    # Keep both possession orders and the change in the try rule for the
    # second period. The drive design has one row even for a scalar snap.
    frame = (
        pl.read_parquet(HOLDOUT / "overtime_2022_2025.parquet")
        .filter(pl.col("period") <= 6)
        .unique(["period", "ot_second"], keep="first", maintain_order=True)
    )
    assert frame.height == 4
    forced = ot_forced_two_point(frame["season"], frame["period"])
    ties = tie_value(frame["start.pos_team_spread"])
    assert forced.shape == ties.shape == (4,)
    assert forced.dtype == np.bool_
    assert ties.dtype == np.float64
    args = (
        frame["pos_score_diff_start"].to_numpy(),
        frame["start.down"].to_numpy(),
        frame["start.distance"].to_numpy(),
        frame["start.yardsToEndzone"].to_numpy(),
        ties,
        frame["ot_second"].to_numpy(),
        forced,
        frame["first_scored"].to_numpy(),
    )
    batch = ot_live_wp(*args)
    assert batch.shape == (4,) and batch.dtype == np.float64
    for i, row in enumerate(frame.iter_rows(named=True)):
        flag = ot_forced_two_point(row["season"], row["period"])
        tie = tie_value(row["start.pos_team_spread"])
        assert flag.shape == tie.shape == ()
        assert flag == forced[i]
        assert tie == ties[i]
        one = ot_live_wp(*(a[i] for a in args))
        assert one.shape == (1,) and one.dtype == np.float64
        np.testing.assert_allclose(one[0], batch[i], rtol=1e-14)


def _overtime_holdout():
    """The 2022-25 overtime holdout through ``ot_live_wp`` with ``cfb_pbp``'s arguments (forced try, first_scored).

    The 12 snaps of shootout periods (2021+, period 7 on) are valued as drives here, as in the card's metrics;
    ``cfb_pbp`` values those rows with the shootout rule.
    """
    from sportsdataverse.cfb.cfb_wp_overtime import ot_forced_two_point, ot_live_wp, tie_value as tv

    f = pl.read_parquet(HOLDOUT / "overtime_2022_2025.parquet")
    p = ot_live_wp(
        f["pos_score_diff_start"].to_numpy(),
        f["start.down"].to_numpy(),
        f["start.distance"].to_numpy(),
        f["start.yardsToEndzone"].to_numpy(),
        tv(f["start.pos_team_spread"].to_numpy()),
        f["ot_second"].to_numpy(),
        ot_forced_two_point(f["season"].to_numpy(), f["period"].to_numpy()),
        f["first_scored"].to_numpy(),
    )
    return f, p, f["won"].cast(pl.Float64).to_numpy()


def test_overtime_holdout_rows_beat_a_coin_flip_through_the_runtime():
    # 2022-25 overtime scrimmage snaps with the possession order the pbp computes.
    f, p, y = _overtime_holdout()
    assert f.height >= 1300
    flat = np.full(len(y), 0.5)
    assert _brier(p, y) < _brier(flat, y) - 0.01
    # the runtime itself under the card's ceilings (observed 0.21073 / 0.60536 at the 2026-12-15 refit; 0.20841 /
    # 0.60022 once ot_first_team stopped requiring a down of 1-4 and 18 rows' possession order was relabeled)
    assert _brier(p, y) <= 0.2108 and _logloss(p, y) <= 0.6054
    assert _logloss(p, y) < _logloss(flat, y)
    assert _brier(f["wp_before"].to_numpy(), y) > 0.35  # the booster's overtime, for scale
    # The level of the commonest state, a tied snap. Observed at the 2026-09-30 refit: 0.584
    # predicted vs 0.496 won (the booster: 0.936), band 0.10. The residual was the second team
    # "level" on snaps the rules can't produce (ot_state_impossible). Observed at the 2026-12-15
    # refit on these 1,391 rows: tied +0.0462 (the 2026-12-01 card on the same rows: +0.0737) and the
    # second team level -0.0393 (+0.0806). The bands are those observed gaps rounded up; only tighten them.
    m = f["pos_score_diff_start"].to_numpy()
    tied = m == 0
    level = tied & f["ot_second"].to_numpy()
    assert abs(p[tied].mean() - y[tied].mean()) < 0.047
    assert abs(p[level].mean() - y[level].mean()) < 0.040


def test_second_team_level_first_snaps_are_scored_separately():
    # #633 concerns the opening snap. Pooling every tied snap hides the
    # residual because long possessions count many times. Select the
    # opening snap before testing the margin, including in later periods.
    f, p, y = _overtime_holdout()
    starts = (
        f.with_columns(predicted=pl.Series(p), actual=pl.Series(y))
        .sort("game_id", "game_play_number")
        .unique(["game_id", "period", "ot_second"], keep="first")
        .filter(pl.col("ot_second") & (pl.col("pos_score_diff_start") == 0))
    )
    # The 2026-12-15 relabeled fixture has 41 such starts. Four are tied
    # despite a first-possession score. Track both populations independently.
    clean = starts.filter(~pl.col("first_scored"))
    assert starts.height == 41 and clean.height == 37
    assert abs(starts["predicted"].mean() - starts["actual"].mean()) < 0.105
    assert abs(clean["predicted"].mean() - clean["actual"].mean()) < 0.111


def test_overtime_states_the_rules_cannot_produce_are_worth_the_tie_value():
    # 2022-25 holdout: 211 live overtime snaps carry a margin their possession order can't have
    # (anyone ahead, the first team not level, the second team level after the first team scored):
    # late scores and mis-filed periods in ESPN's feed. Their teams won 0.536; the rules read the
    # second team "level" at about 0.9. The 124 consistent second-team level snaps keep the rules'
    # value, and the rules are right there: 0.891 predicted, 0.887 won.
    from sportsdataverse.cfb.cfb_wp_overtime import _params, ot_state_impossible, tie_value as tv

    f, p, y = _overtime_holdout()
    m, sec, fs = f["pos_score_diff_start"].to_numpy(), f["ot_second"].to_numpy(), f["first_scored"].to_numpy()
    bad = ot_state_impossible(m, sec, fs)
    assert bad.sum() >= 200 and abs(y[bad].mean() - 0.5) < 0.06
    b = _params()["bound"]
    assert np.allclose(p[bad], np.clip(tv(f["start.pos_team_spread"].to_numpy())[bad], b, 1 - b))
    clean_level = (m == 0) & sec & ~fs
    assert clean_level.sum() >= 100
    assert abs(p[clean_level].mean() - y[clean_level].mean()) < 0.01
    assert p[clean_level].mean() > 0.85  # not shrunk toward the tie value


def test_impossible_overtime_states_by_rule():
    from sportsdataverse.cfb.cfb_wp_overtime import ot_state_impossible

    #           first level, first behind, second ahead, second level, same after a first score, second behind
    margin = [0, -3, 7, 0, 0, -7]
    second = [False, False, True, True, True, True]
    scored = [False, False, False, False, True, True]
    assert ot_state_impossible(margin, second, scored).tolist() == [False, True, True, False, True, False]
    assert ot_state_impossible(margin, second).tolist() == [False, True, True, False, False, False]
    assert not ot_state_impossible([np.nan], [False]).any()


def test_first_scored_follows_the_first_teams_score_in_real_overtimes():
    # Akron (first) scores on its first overtime snap; Kent State's snaps after it are second, behind
    # by the touchdown and its kick: a state the rules allow, so its value is the rules'.
    # Louisiana is second and level after ULM's interception: nobody has scored.
    from sportsdataverse.cfb.cfb_pbp import _ot_first_scored, _ot_second

    for game_id, expect in ((401762856, True), (401761665, False)):
        plays = _plays(game_id)
        f = plays.with_columns(
            fs=pl.Series(_ot_first_scored(plays)),
            sec=pl.Series(list(_ot_second(plays, "start.pos_team.id")), dtype=pl.Boolean),
        ).filter((pl.col("period") == 5) & pl.col("sec") & pl.col("start.down").is_between(1, 4))
        assert f.height and f["fs"].to_list() == [expect] * f.height, game_id
    kent = _plays(401762856).filter(pl.col("period") == 5)
    assert _ot_first_scored(kent, inclusive=True)[0] and not _ot_first_scored(kent)[0]  # the touchdown row


def test_the_overtime_start_agrees_with_the_tie_value_regulation_ends_on():
    # ACC-0304: regulation ends a tied game on tie_value(spread); the first overtime snap is the
    # roll for the team that got the ball. Averaged over the coin toss the two should agree. With
    # a spread-free drive model a 30-point favorite's 0.742 at the horn read 0.556 at the toss;
    # the spread/10 drive term (2026-12-15) brings it to 0.677. Observed max gap over +-30: 0.0651.
    from sportsdataverse.cfb.cfb_wp_overtime import ot_live_wp, tie_value as tv

    gaps = []
    for spread in (-30, -14, -7, 0, 7, 14, 30):
        t = float(tv([spread])[0])
        first = ot_live_wp([0], [1], [10], [25], [t], [False])[0]
        other_first = ot_live_wp([0], [1], [10], [25], [1 - t], [False])[0]
        toss = 0.5 * first + 0.5 * (1 - other_first)
        gaps.append(abs(toss - t))
        assert (toss - 0.5) * spread >= 0  # the favorite stays the favorite
    assert max(gaps) < 0.066
    assert gaps[3] < 1e-9  # a pick'em is exactly level


def test_the_card_pins_the_boosters_it_corrects():
    # q is P(reach OT) layered on boosters that never saw an OT game. A retrained booster --
    # above all one trained WITH overtime games -- must come with a refit, or this goes red.
    import hashlib

    from sportsdataverse.cfb.model_cards import _MODEL_DIR, load_model_card

    card = load_model_card("wp_ot_reach")
    pins = card["corrects"]
    assert set(pins) == {"wp_spread.ubj", "wp_naive.ubj"}
    for name, sha in pins.items():
        assert hashlib.sha256((_MODEL_DIR / name).read_bytes()).hexdigest() == sha, name
    # and its own booster: the one the card's holdout metrics were computed with
    assert hashlib.sha256((_MODEL_DIR / "wp_ot_reach.ubj").read_bytes()).hexdigest() == card["sha256"]


def test_the_card_records_a_disjoint_holdout_that_the_fix_improves():
    from sportsdataverse.cfb.model_cards import load_model_card

    card = load_model_card("wp_ot_reach")
    assert card["training_seasons"] == [2004, 2021] and card["holdout_seasons"] == [2022, 2025]
    assert card["early_stopping"]["valid_seasons"][1] <= card["training_seasons"][1]
    m = card["holdout_metrics"]
    for block in ("regulation", "q4"):
        # game-clustered bootstrap: the Brier change is an improvement, not noise
        assert m[block]["brier_delta"]["ci95"][1] < 0, block
    for block in ("regulation", "q4", "tied_last_2m", "overtime"):
        assert m[block]["after"]["brier"] < m[block]["before"]["brier"], block
        assert m[block]["after"]["logloss"] < m[block]["before"]["logloss"], block
    # the spread-free surface goes through the same correction
    assert m["regulation"]["naive_after"]["brier"] < m["regulation"]["naive_before"]["brier"]
    assert m["regulation"]["naive_after"]["logloss"] < m["regulation"]["naive_before"]["logloss"]
    # Old bound 0.005 (0.0008 at the 2026-09-30 refit); new measured 0.0072 (mean_after 0.655 vs won 0.6478),
    # 2026-12-01: re-baselined on the owner's approval for the full CFB retrain; follow-up investigation pending.
    # Bound = the measured value rounded to the safe side at 1e-4 (the card is deterministic).
    assert abs(m["tied_last_2m"]["mean_after"] - m["tied_last_2m"]["won"]) <= 0.0073
    # Ceilings are the values the 2026-09-30 refit observed: a refit may only hold or improve
    # them, never raise them to pass.
    assert m["q4"]["after"]["brier"] <= 0.07289
    # 2026-12-15 refit (impossible states, spread/10, fitted bound) on the rebuilt 1,391-row overtime
    # holdout: Brier 0.21073, log loss 0.60536 (the 2026-12-01 card on those rows: 0.21907 / 0.63391).
    assert m["overtime"]["after"]["brier"] <= 0.2108
    assert m["overtime"]["after"]["logloss"] <= 0.6054
    assert m["overtime"]["after"]["logloss"] < m["overtime"]["flat_half"]["logloss"]
    assert abs(m["overtime"]["tied_gap"]) < 0.047 and abs(m["overtime"]["second_level_gap"]) < 0.040


def test_the_live_bound_is_fitted_inside_its_range():
    # The 2026-12-01 grid stopped at its top (0.10) with the 2004-21 log loss still falling; the
    # bound is now fitted by a bounded minimizer and the fit fails at an end (tools/fit_cfb_wp_overtime.py).
    from sportsdataverse.cfb.model_cards import load_model_card
    from tools.fit_cfb_wp_overtime import BOUND_EDGE, BOUND_MAX

    ot = load_model_card("wp_ot_reach")["overtime"]
    b, losses = ot["live_bound"], ot["live_bound_train_logloss"]
    assert BOUND_EDGE < b < BOUND_MAX - BOUND_EDGE
    assert losses["fitted"] <= min(losses["grid"].values()) + 1e-5
    assert ot["drive_model"]["features"][-1] == "spread/10" and len(ot["drive_model"]["coef"][0]) == 8


def test_q4_one_score_holdout_rows_hold_calibration_through_the_runtime():
    _base_wp_is_in_sample_on((2022, 2025))
    # Every 2022-25 Q4 scrimmage snap within eight points (43,182 rows, 1,830 games), scored
    # through the runtime. The correction pulls a leader toward the tie value; it must not cost
    # calibration anywhere in the fourth, above all to leaders with time left. Observed at the
    # 2026-09-30 refit (Brier before -> after): all 0.17262 -> 0.17046; last five minutes
    # 0.15932 -> 0.15446; leading with 5-15 minutes left 0.14402 -> 0.14407 (the mean gap
    # 0.014 -> -0.005). The leader band is that observed hold.
    from sportsdataverse.cfb.cfb_wp_overtime import adjust_wp
    from sportsdataverse.cfb.model_vars import wp_final_names, wp_start_columns

    f = pl.read_parquet(HOLDOUT / "q4_one_score_2022_2025.parquet")
    assert f.height >= 40_000
    X = f.select([pl.col(src).alias(name) for src, name in zip(wp_start_columns, wp_final_names)])
    y = f["won"].cast(pl.Float64).to_numpy()
    before = f["wp_before"].to_numpy()
    after = adjust_wp(before, X)
    t = f["start.adj_TimeSecsRem"].to_numpy()
    d = f["pos_score_diff_start"].to_numpy()
    late = t <= 300
    assert _brier(after, y) < _brier(before, y)
    for name, m in (
        ("last 5", late),
        ("tied", late & (d == 0)),
        ("leading", late & (d > 0)),
        ("trailing", late & (d < 0)),
    ):
        assert _brier(after[m], y[m]) < _brier(before[m], y[m]), name
    lead_early = (d > 0) & ~late
    assert _brier(after[lead_early], y[lead_early]) <= _brier(before[lead_early], y[lead_early]) + 0.0001
    assert abs(after[lead_early].mean() - y[lead_early].mean()) < abs(before[lead_early].mean() - y[lead_early].mean())


#: One late-fourth regulation value per published surface, pinned as observed on the committed
#: card (re-pinned on the 2026-12-01 WP retrain and overtime refit). With ``adjust_wp`` an identity in
#: regulation every one of them moves (see the PR's mutation run), so none of these surfaces can drop the
#: correction silently. They also guard C-NF-2: the retrained boosters read the published 2H-kickoff flag,
#: and putting the retired ``1 - is_home`` shim back moves the 401754554 rows off these values (registry
#: rows ``cfb-wp-flag-pipeline`` / ``cfb-wp-flag-fourth-down``).
REGULATION_PINS = [
    # Virginia, tied 24-24, 2nd and 10 with 0:10 left: the booster alone read ~0.7
    (401754554, 171, "Chandler Morris pass complete", "wp_before", 0.5113),
    (401754554, 171, "Chandler Morris pass complete", "wp_before_naive", 0.5473),
    # Louisville's kickoff right after its tying field goal, 1:08 left
    (401754554, 165, "Nick Keller kickoff", "wp_before", 0.5326),
    # Louisville up 3, 4th down at its own 44 with 4:31 left: the punt branch (and go / FG)
    (401754554, 153, "Elijah Slibeck punt", "punt_wp", 0.6279),
    (401754554, 153, "Elijah Slibeck punt", "go_wp", 0.5310),  # 0.5325 before the 2026-12-02 R3 fd refit
    (401754554, 153, "Elijah Slibeck punt", "fg_wp", 0.4793),
    # Kent State's touchdown at 2:04 to trail by two: the try boards (a two ties it)
    (401762856, 169, "B.Finley pass complete short", "xp_wp", 0.2486),
    (
        401762856,
        169,
        "B.Finley pass complete short",
        "two_pt_wp",
        0.2947,
    ),  # 0.2935 after #457, 0.3325 before it; 0.2947 on the #1634 refit (3,560 rows)
]


@pytest.mark.parametrize(("game_id", "play", "text", "col", "expected"), REGULATION_PINS)
def test_regulation_surfaces_carry_the_overtime_correction(game_id, play, text, col, expected):
    r = _plays(game_id).filter(pl.col("game_play_number") == play).row(0, named=True)
    assert text in r["text"] and r["period"] == 4
    assert abs(r[col] - expected) < 0.001, (col, r[col])


def test_possession_order_is_inferred_from_the_margin_only_when_unknown():
    from sportsdataverse.cfb.cfb_wp_overtime import infer_second_possession

    got = infer_second_possession([True, None, False, None], [0, -3, 0, 0])
    assert got.tolist() == [True, True, False, False]
    assert infer_second_possession(None, [0, 7]).tolist() == [False, True]


def test_a_second_overtime_filed_as_the_first_is_valued_as_the_second_and_its_timeouts_are_level_with_the_snap():
    # South Florida @ San José State, Hawaii Bowl 2024 (ESPN's captured summary). ESPN files San José
    # State's second-overtime possession (rows 215-220, level after both teams scored touchdowns in
    # the first) under period 5, so by the label it read as the second team level after South Florida
    # scored: a state the rules can't produce (published ~0.90, San José State lost), valued at the tie
    # from 2026-12-15. ``period`` now counts the possessions: San José State opens the second overtime
    # (period 6) level, a state the rules value. The three "Timeout San José State" rows before the
    # first overtime snap read 0.94 / 0.89 / 0.92 between a 0.49 horn and that snap; they carry the
    # snap's board (ACC-0304).
    from sportsdataverse.cfb.cfb_wp_overtime import _params, tie_value as tv

    plays = _plays(401677087)
    rows = {r["game_play_number"]: r for r in plays.iter_rows(named=True)}
    for n in range(215, 221):
        r = rows[n]
        assert r["period.number"] == 5 and r["period"] == 6, n
        assert r["start.pos_team.id"] == 23 and r["pos_score_diff_start"] == 0
    possession = [rows[n]["wp_before"] for n in range(215, 221)]
    assert max(possession) - min(possession) > 0.05  # no longer flat at the tie value
    # ESPN files San José State's field goal (the possession's end) after South Florida's answering snaps,
    # which read level: as the second team after a first-team score, a state the rules can't produce (it
    # read 0.90, the second team needing only a field goal)
    b = _params()["bound"]
    for n in (221, 222):
        r = rows[n]
        assert r["start.pos_team.id"] == 58 and r["period"] == 6 and r["pos_score_diff_start"] == 0
        assert abs(r["wp_before"] - np.clip(tv([r["start.pos_team_spread"]])[0], b, 1 - b)) < 1e-5, n
    first_snap = rows[202]
    assert first_snap["type.text"] == "Pass Reception" and first_snap["start.pos_team.id"] == 58
    for n in (199, 200, 201):
        r = rows[n]
        assert r["type.text"] == "Timeout" and r["start.team.id"] == 23 and r["period"] == 5
        assert r["start.pos_team.id"] == r["end.pos_team.id"] == first_snap["start.pos_team.id"]
        assert r["start.def_pos_team.id"] == r["end.def_pos_team.id"] == 23
        for suffix in ("", "_naive"):
            assert abs(r["wp_before" + suffix] - first_snap["wp_before" + suffix]) < 1e-6
            assert r["wpa" + suffix] == 0
    # the horn: the last regulation play hands its board to the first snap with no spike between
    assert abs(rows[197]["home_wp_after"] - rows[199]["home_wp_before"]) < 1e-6
    # San José State's fourth down at the 2 in that possession gets a board: it had none as an impossible
    # state, and read FG 0.977 / go 0.765 before that
    fourth = rows[220]
    assert fourth["start.down"] == 4 and fourth["start.yardsToEndzone"] == 2
    assert 0.4 < fourth["go_wp"] < 0.65 and fourth["fg_wp"] < fourth["go_wp"]
    assert fourth["fourth_down_recommendation"] == "go"
    # a consistent fourth down in the same game keeps its board: San José State's 4th and goal at -7
    assert rows[214]["fourth_down_recommendation"] == "go" and rows[214]["go_wp"] > 0.1


def test_end_states_count_the_rows_own_first_team_score(monkeypatch):
    # cfb_pbp scores start states against scores on EARLIER rows of the period and end states against
    # scores up to and including the row: Akron's first-snap touchdown in 401762856 ends with the first
    # team having scored, so a second-team end state there at level would be impossible.
    from sportsdataverse.cfb import cfb_pbp

    seen = []
    real = cfb_pbp._adjust_wp

    def spy(wp, X, second=None, forced=None, first_scored=None):
        seen.append(first_scored)
        return real(wp, X, second=second, forced=forced, first_scored=first_scored)

    monkeypatch.setattr(cfb_pbp, "_adjust_wp", spy)
    _plays.cache_clear()
    try:
        plays = _plays(401762856)
    finally:
        _plays.cache_clear()
    td = int(np.flatnonzero((plays["period"] == 5).to_numpy())[0])  # Akron's first overtime snap, the touchdown
    assert plays["type.text"][td] == "Passing Touchdown"
    calls = [c for c in seen if c is not None and len(c) == plays.height]
    assert len(calls) >= 2  # the start and the end state of each WP surface
    assert any(not c[td] for c in calls) and any(c[td] for c in calls)
    assert all(c[td + 1] for c in calls)  # Kent State's first snap: Akron has scored either way


def test_a_card_without_the_spread_column_is_the_model_it_was_fitted_as(monkeypatch):
    # The 2026-12-01 card has 7 drive columns; read now, its spread/10 coefficients are 0.
    import copy

    from sportsdataverse.cfb import cfb_wp_overtime as rt

    card = copy.deepcopy(rt.load_model_card("wp_ot_reach"))
    card["overtime"]["drive_model"]["coef"] = [row[:7] for row in card["overtime"]["drive_model"]["coef"]]
    at_zero = rt._drive_probs([25, 3], [1, 3], [10, 3], [0.0, 0.0])
    monkeypatch.setattr(rt, "load_model_card", lambda name: card)
    rt._params.cache_clear()
    try:
        assert rt._params()["coef"].shape == (3, 8) and not rt._params()["coef"][:, -1].any()
        assert np.allclose(rt._drive_probs([25, 3], [1, 3], [10, 3], [14.0, -14.0]), at_zero)
    finally:
        rt._params.cache_clear()


def test_the_overtime_functions_broadcast_scalars_against_arrays():
    # Public callers mix scalars and arrays (round 2 of the 2026-12-15 refit found np.broadcast_to raising).
    from sportsdataverse.cfb.cfb_wp_overtime import (
        ot_live_wp,
        ot_possession_over_wp,
        ot_state_impossible,
        ot_touchdown_wp,
    )

    mixed = ot_live_wp(0, 1, 10, 25, [0.3, 0.7], [False, False])
    each = [ot_live_wp([0], [1], [10], [25], [t], [False])[0] for t in (0.3, 0.7)]
    assert mixed.shape == (2,) and np.allclose(mixed, each)
    assert ot_possession_over_wp(0, [0.3, 0.7], [False, False]).shape == (2,)
    assert ot_touchdown_wp(0, [0.3, 0.7], [False, True]).shape == (2,)
    # a null possession order is inferred from the margin, a null first-scored flag reads False
    assert ot_state_impossible([0, 0, 3], [np.nan, True, None], [False, np.nan, None]).tolist() == [False, False, True]


def test_a_period_filed_as_scoring_rows_names_its_first_team():
    # ESPN files some overtime periods as scoring rows at down 0 (published play_by_play rows). Reading
    # only downs 1-4 named the touchdown's team first in 12 such 2022-25 periods and left 26 with no
    # first team at all; the first play with a team that is not a stoppage or a flag decides it.
    from sportsdataverse.cfb.cfb_wp_overtime import ot_first_scored, ot_first_team

    f = pl.DataFrame(
        {
            # 401634108 (2024) OT1: Vanderbilt's field goal, then the other team's winning touchdown;
            # 401525464 (2023) OT1: the scoring rows (Timeout, field goal, touchdown) ahead of the drives;
            # 401677087 (2024) OT3: a two-point shootout period, both attempts filed under San José State
            "game_id": [401634108] * 2 + [401525464] * 4 + [401677087] * 2,
            "period": [5, 5, 5, 5, 5, 5, 7, 7],
            "start.down": [0, 1, 0, 0, 1, 1, 0, 0],
            "type.text": [
                "Field Goal Good",
                "Passing Touchdown",
                "Timeout",
                "Field Goal Good",
                "Rushing Touchdown",
                "Rush",
                "Two Point Pass",
                "Two Point Pass",
            ],
            "start.pos_team.id": [16, 304, 103, 103, 2459, 103, 58, 58],
        }
    )
    first = f.select(ot_first_team(f.columns)).to_series().to_list()
    assert first == [16, 16, 103, 103, 103, 103, 58, 58]
    # the touchdown team answers the field goal: it is second, and the first team has scored
    assert f.select(ot_first_scored(f.columns)).to_series().to_list() == [
        False,
        True,
        False,
        False,
        True,
        True,
        False,
        False,
    ]


def test_regulation_timeout_rows_take_the_next_snaps_board():
    # A regulation Timeout row is the same stoppage as an overtime one: filed under the team that called it
    # with the previous row's stale start, the booster read 401762461's "Timeout Western Michigan" at 0:03
    # of a tied fourth quarter at home 0.533 against the next snap's 0.292, and 401761665's "Timeout
    # Louisiana" at 3:40 at 0.657 against 0.509: two of the 44 regulation Timeout rows, of the 3,192 with a next
    # snap in the same quarter in the 404 reprocessed 2014-25 overtime games, more than 0.10 off that snap's
    # board. It now takes the board.
    checked = 0
    for gid in (401762461, 401761665):
        plays = _plays(gid).with_row_index("i")
        real = plays.filter(pl.col("type.text") != "Timeout")
        for r in plays.filter((pl.col("type.text") == "Timeout") & (pl.col("period") <= 4)).iter_rows(named=True):
            nxt = real.filter(pl.col("i") > r["i"]).head(1)
            if not nxt.height or nxt["half"][0] != r["half"] or nxt["period"][0] > 4:
                continue
            n = nxt.row(0, named=True)
            want = n["wp_before"] if n["start.pos_team.id"] == r["start.pos_team.id"] else 1 - n["wp_before"]
            assert abs(r["wp_before"] - want) < 1e-6, (gid, r["text"])
            assert abs(r["home_wp_before"] - n["home_wp_before"]) < 1e-6 and r["wpa"] == 0
            checked += 1
    assert checked >= 10
    late = _row(401762461, "Timeout Western Michigan, clock 00:03")
    assert abs(late["home_wp_before"] - 0.292) < 0.005
