"""Offline tests for ``sportsdataverse.nfl.ep_wp.calculate_wpa``.

``calculate_wpa`` lifts the WPA-*derivation* half of
``NFLPlayProcess.__process_wpa`` into a shared, model-free function.  It
consumes a frame that **already** carries the scored win-probability point
estimates under the ESPN-internal names (``wp_before`` / ``wp_touchback`` /
``wp_after``) plus the play-classification / flag columns, and derives the
``wp_before`` / ``wp_after`` overlays, the posteam->home perspective columns,
the end-of-half / OT ``wp_after`` two-path, and ``wpa = wp_after - wp_before``.
The score and game boundary tests read the model inputs from captured NFL
games. Fixture provenance is in fixtures/score_boards/README.md.

Tests
-----
* A normal play: ``wpa == lead(home_wp) - home_wp`` from the posteam's
  perspective, and the posteam->home sign flip is exercised by mixing a
  posteam-is-home play with a posteam-is-away play.
* A kickoff play exercising the leading ``wp_before`` -> ``wp_touchback``
  overlay (the Task-2-style dropped-leading-block guard).
* An end-of-half / OT play exercising the ``wp_after`` two-path.
* A two-game concatenated frame asserting NO cross-game leak: the first play
  of game 2 must not borrow game 1's last ``wp_before`` as its lead, and the
  end-of-game ``game_play_number == max()`` branch must be scoped per game.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nfl.ep_wp import calculate_wpa


# ---------------------------------------------------------------------------
# Fixture builder
# ---------------------------------------------------------------------------

# Column superset the derivation references.  Every flag defaults to a benign
# value; individual rows override only what they need.  ``homeTeamId`` defaults
# to "H"; set ``start.pos_team.id`` / ``end.pos_team.id`` to "H" (posteam is
# home) or "A" (posteam is away) per row to exercise the perspective flip.
_DEFAULT_ROW = {
    "type.text": "Pass Reception",
    "wp_before": 0.5,
    "wp_touchback": 0.5,
    "wp_after": 0.5,
    "homeTeamId": "H",
    "start.pos_team.id": "H",
    "end.pos_team.id": "H",
    "start.pos_team_receives_2H_kickoff": False,
    "change_of_pos_team": False,
    "scoringPlay": False,
    "kickoff_onside": False,
    "end_of_half": False,
    "status_type_completed": False,
    "pos_score_diff_end": 0,
    "lead_play_type": "Pass Reception",
    "lead_pos_team": "H",
    "game_play_number": 1,
}


def _frame(game_id: str, rows: list[dict]) -> pl.DataFrame:
    """Build a single-game frame from partial row dicts (defaults filled in)."""
    full = []
    for i, r in enumerate(rows):
        merged = dict(_DEFAULT_ROW)
        merged.update(r)
        merged["game_id"] = game_id
        merged.setdefault("game_play_number", i + 1)
        if "game_play_number" not in r:
            merged["game_play_number"] = i + 1
        full.append(merged)
    return pl.DataFrame(full)


# ---------------------------------------------------------------------------
# Single-game derivation
# ---------------------------------------------------------------------------


def test_normal_play_wpa_is_lead_home_wp_difference() -> None:
    """A normal mid-game play: wpa = wp_after - wp_before.

    Play 0 is a normal scrimmage play whose ``wp_after`` resolves (via the
    change-of-possession / scoring otherwise-branch) to the model ``wp_after``
    value supplied.  ``wpa = wp_after - wp_before``.
    """
    df = _frame(
        "G1",
        [
            # posteam == home; nothing special -> wp_after stays at 0.7
            {"wp_before": 0.6, "wp_after": 0.7},
            # a trailing benign play so play 0 is mid-game (has a lead)
            {"wp_before": 0.7, "wp_after": 0.7},
        ],
    )
    out = calculate_wpa(df)
    # play 0: wp_after (0.7) - wp_before (0.6) = 0.1
    assert out["wpa"].to_list()[0] == pytest.approx(0.1)
    # first-class lowercase aliases present
    assert "wp" in out.columns
    assert "def_wp" in out.columns
    assert "home_wp" in out.columns
    assert "away_wp" in out.columns


def test_posteam_to_home_perspective_flip() -> None:
    """home_wp / away_wp flip with the posteam->home perspective.

    For a posteam-is-home play, ``home_wp_before == wp_before`` and
    ``away_wp_before == 1 - wp_before``.  For a posteam-is-away play the two
    swap.  This is the headline team-flip sign assertion.
    """
    df = _frame(
        "G1",
        [
            # posteam is HOME
            {"wp_before": 0.62, "wp_after": 0.62, "start.pos_team.id": "H", "end.pos_team.id": "H"},
            # posteam is AWAY
            {"wp_before": 0.62, "wp_after": 0.62, "start.pos_team.id": "A", "end.pos_team.id": "A"},
        ],
    )
    out = calculate_wpa(df)
    # row 0 (posteam home): home_wp_before is the offense wp (0.62)
    assert out["home_wp_before"].to_list()[0] == pytest.approx(0.62)
    assert out["away_wp_before"].to_list()[0] == pytest.approx(1 - 0.62)
    # row 1 (posteam away): home_wp_before is the *defense* wp (1 - 0.62)
    assert out["home_wp_before"].to_list()[1] == pytest.approx(1 - 0.62)
    assert out["away_wp_before"].to_list()[1] == pytest.approx(0.62)
    # first-class home_wp mirrors home_wp_before
    assert out["home_wp"].to_list() == pytest.approx(out["home_wp_before"].to_list())


def test_kickoff_uses_touchback_wp_before() -> None:
    """Kickoff -> wp_before replaced by wp_touchback (leading overlay)."""
    df = _frame(
        "G1",
        [
            {
                "type.text": "Kickoff",
                "wp_before": 0.99,  # ignored -- replaced by touchback
                "wp_touchback": 0.40,
                "wp_after": 0.45,
            },
            {"wp_before": 0.45, "wp_after": 0.45},
        ],
    )
    out = calculate_wpa(df)
    # wp_before for the kickoff row is overlaid to the touchback value
    assert out["wp_before"].to_list()[0] == pytest.approx(0.40)
    # wpa = wp_after (0.45) - wp_before (0.40 touchback) = 0.05
    assert out["wpa"].to_list()[0] == pytest.approx(0.05)


def test_end_of_half_two_path() -> None:
    """End-of-half play exercises the wp_after two-path.

    When ``end_of_half`` is set, posteam unchanged and not a timeout, the
    ``wp_after`` is taken from ``lead_wp_before`` (the next play's pre-snap
    win probability) rather than the model ``wp_after``.
    """
    df = _frame(
        "G1",
        [
            # end-of-half play; posteam unchanged (start == lead_pos_team == "H")
            {
                "wp_before": 0.55,
                "wp_after": 0.99,  # ignored -- two-path takes lead_wp_before
                "end_of_half": True,
                "start.pos_team.id": "H",
                "lead_pos_team": "H",
            },
            # the lead play whose wp_before (0.61) flows into row 0's wp_after
            {"wp_before": 0.61, "wp_after": 0.61},
        ],
    )
    out = calculate_wpa(df)
    # row 0 wp_after == lead_wp_before == 0.61; wpa = 0.61 - 0.55 = 0.06
    assert out["wp_after"].to_list()[0] == pytest.approx(0.61)
    assert out["wpa"].to_list()[0] == pytest.approx(0.06)


def test_end_of_game_winner_gets_wp_after_one() -> None:
    """Final play of a completed game with a positive score diff -> wp_after = 1.0."""
    df = _frame(
        "G1",
        [
            {
                "wp_before": 0.80,
                "wp_after": 0.80,
                "status_type_completed": True,
                "lead_play_type": None,  # no next play -> end-of-game branch
                "pos_score_diff_end": 4,  # offense leads -> wins
                "game_play_number": 1,
            },
        ],
    )
    out = calculate_wpa(df)
    assert out["wp_after"].to_list()[0] == pytest.approx(1.0)
    # wpa = 1.0 - 0.80 = 0.20
    assert out["wpa"].to_list()[0] == pytest.approx(0.20)


# ---------------------------------------------------------------------------
# No cross-game leak
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def boards() -> pl.DataFrame:
    return pl.read_parquet(Path(__file__).parent / "fixtures/score_boards/wp.parquet")


@pytest.mark.parametrize(
    ("play", "oracle"),
    [(2512050212180, -0.0010337750427424908), (4011279173335, -0.11537113799829035)],
)
def test_return_td_with_an_unchanged_kickoff_margin_uses_the_start_team(play: int, oracle: float) -> None:
    captured = pl.read_parquet(Path(__file__).parent / "fixtures/score_boards/returns.parquet")
    game = captured.filter(pl.col("game_id") == play // 10000)
    idx = game["id"].to_list().index(play)
    score, kick = game.slice(idx, 2).to_dicts()
    assert score["start.pos_team.id"] != score["end.pos_team.id"]
    assert score["start.pos_team.id"] == kick["start.pos_team.id"]
    assert score["pos_score_diff_start"] == kick["pos_score_diff_start"]
    scored = calculate_wpa(game).row(idx, named=True)
    assert scored["wp_after"] == pytest.approx(1 - score["wp_after"])
    assert scored["wpa"] < 0
    assert abs(scored["wpa"] - oracle) < abs(score["wp_after"] - score["wp_before"] - oracle)


def test_completed_ties_finish_at_half_for_both_teams() -> None:
    captured = pl.read_parquet(Path(__file__).parent / "fixtures/score_boards/ties.parquet")
    games = calculate_wpa(captured)
    last = games.group_by("game_id").last()
    assert last.height == 18
    assert last["status_type_completed"].all()
    assert last["pos_score_diff_end"].to_list() == [0] * last.height
    for col in ("wp_after", "home_wp_after", "away_wp_after", "def_wp_after"):
        assert last[col].to_list() == [0.5] * last.height
    # Washington's last attempt in Cincinnati, also 0.5 in nflverse.
    play = games.filter(pl.col("id") == 4008745555592).row(0, named=True)
    assert play["wpa"] == pytest.approx(0.5 - play["wp_before"])


def test_no_cross_game_leak_on_lead(boards: pl.DataFrame) -> None:
    # Leave out the final rush from both games so each tail still has a real lead
    # play type. Only the per-game max can terminate these different-length frames.
    first, second = (boards.filter(pl.col("game_id") == game).head(-1) for game in (221117013, 220908034))
    assert first["game_play_number"][-1] < second["game_play_number"][-1]
    assert first["lead_play_type"][-1] == second["lead_play_type"][-1] == "Rush"
    joined = calculate_wpa(pl.concat([first, second]))
    assert joined["wp_after"][first.height - 1] == joined["wp_after"][-1] == 1.0
    cols = ["id", "wp_before", "wp_after", "wpa"]
    assert joined.select(cols).equals(pl.concat([calculate_wpa(game).select(cols) for game in (first, second)]))
    punt = joined["id"].to_list().index(2211170130307)
    assert joined["start.pos_team.id"][punt] != joined["start.pos_team.id"][punt + 1]
    assert joined["wp_after"][punt] == pytest.approx(1 - joined["wp_before"][punt + 1])


@pytest.mark.parametrize(
    "play, kick",
    [
        (4008745011764, 4008745011807),  # TD and extra point in one row
        (4014340303732, 4014340303758),  # field goal, timeout, kickoff
        (2609240080793, 2609240080849),  # interception return
        (2209080343603, 2209080343701),  # safety from the conceding side
        (2209220222102, 2209220222103),  # ESPN instead starts with the scorer
        (2212150343009, 2212150343010),
        (4009517151279, 4009517151321),
    ],
)
def test_a_score_ends_on_the_kickoffs_board(boards: pl.DataFrame, play: int, kick: int) -> None:
    out = calculate_wpa(boards.filter(pl.col("game_id") == play // 10000))
    assert out.filter(pl.col("id") == play)["home_wp_after"].item() == pytest.approx(
        out.filter(pl.col("id") == kick)["home_wp_before"].item()
    )


@pytest.mark.parametrize("play", [2211170131015, 2609170162526, 4007916623683])
def test_unreconciled_field_goals_keep_the_model_end(boards: pl.DataFrame, play: int) -> None:
    # Opposing points, points already on the board, and a spike with the FG omitted.
    game = boards.filter(pl.col("game_id") == play // 10000)
    idx = game["id"].to_list().index(play)
    out = calculate_wpa(game)
    assert out["wp_after"][idx] == game["wp_after"][idx]
    assert out["home_wp_after"][idx] != pytest.approx(out["home_wp_before"][idx + 1])


@pytest.mark.parametrize(
    "play, optional",
    [
        (4007917071455, "pos_score_diff_start"),  # touchdown label alone
        (4012202632600, "pos_score_diff_start"),  # td_play alone
        (4014378651267, "td_play"),  # scoringPlay alone
    ],
)
def test_score_handoff_on_reduced_input_schemas(boards: pl.DataFrame, play: int, optional: str) -> None:
    # Project real rows onto supported schemas without inventing a score or flag.
    game = boards.filter(pl.col("game_id") == play // 10000).drop(optional)
    idx = game["id"].to_list().index(play)
    out = calculate_wpa(game)
    assert out["home_wp_after"][idx] == pytest.approx(out["home_wp_before"][idx + 1])
    assert out["wp_after"][idx] != pytest.approx(game["wp_after"][idx])


def test_a_touchdown_with_its_own_try_row_keeps_its_end(boards: pl.DataFrame) -> None:
    game = boards.filter(pl.col("game_id") == 231221029)
    td = game["id"].to_list().index(2312210290206)
    out = calculate_wpa(game)
    assert out["wp_after"][td] == pytest.approx(game["wp_after"][td])
    assert out["wp_before"][td + 1] == pytest.approx(out["wp_after"][td])
    assert out["home_wp_after"][td + 1] == pytest.approx(out["home_wp_before"][td + 2])


def test_change_of_possession_scoring_branches() -> None:
    """The possession-change wp_after branches key on who runs the NEXT play.

    ``wp_after`` is stated in the start-possession team's perspective and is
    borrowed from the next play's ``wp_before``, which is stated in the next
    play's possession perspective. So when ``start.pos_team.id !=
    end.pos_team.id``:
      * the next play belongs to the other team (``lead_pos_team != start``):
        a turnover, a pick, a fumble -- or a pick-six, after which the scorer
        runs the try -- ``wp_after = 1 - lead_wp_before``
      * the next play is still this team's (an ESPN ``end.team`` that flipped on
        a play that kept the ball): ``wp_after = lead_wp_before``
    ``scoringPlay`` no longer chooses the branch: the old scoring branch took
    ``lead_wp_before`` unflipped and published the complement of the truth on
    every defensive touchdown (sweep item N19).

    Hand-computed expected values:
        lead_wp_before is play-1's wp_before = 0.70 in both frames.
        other team next:  wp_after = 1 - 0.70 = 0.30 (with or without a score)
        same team next:   wp_after =     0.70
    """
    # --- scoringPlay=False: turnover / change of possession without score ---
    df_no_score = _frame(
        "G1",
        [
            {
                "wp_before": 0.50,
                "wp_after": 0.99,  # ignored — overwritten by pos-change branch
                "start.pos_team.id": "H",
                "end.pos_team.id": "A",  # possession changes
                "lead_pos_team": "A",  # ...and A runs the next play
                "scoringPlay": False,
            },
            # lead play — its wp_before (0.70) flows into play-0's wp_after
            {"wp_before": 0.70, "wp_after": 0.70, "start.pos_team.id": "A", "end.pos_team.id": "A"},
        ],
    )
    out_no_score = calculate_wpa(df_no_score)
    # wp_after = 1 - lead_wp_before = 1 - 0.70 = 0.30
    assert out_no_score["wp_after"].to_list()[0] == pytest.approx(0.30)
    assert out_no_score["wpa"].to_list()[0] == pytest.approx(0.30 - 0.50)

    # --- ESPN's end.team flipped, but H runs the next play: no flip ---
    df_kept = _frame(
        "G3",
        [
            {
                "wp_before": 0.50,
                "wp_after": 0.99,
                "start.pos_team.id": "H",
                "end.pos_team.id": "A",  # ESPN says the ball changed hands...
                "lead_pos_team": "H",  # ...but H snaps the next play
                "scoringPlay": False,
            },
            {"wp_before": 0.70, "wp_after": 0.70},
        ],
    )
    assert calculate_wpa(df_kept)["wp_after"].to_list()[0] == pytest.approx(0.70)

    # --- scoringPlay=True: pick-six / fumble-TD style ---
    df_score = _frame(
        "G2",
        [
            {
                "wp_before": 0.50,
                "wp_after": 0.99,  # ignored — overwritten by pos-change branch
                "start.pos_team.id": "H",
                "end.pos_team.id": "A",  # possession changes (scoring team keeps ball)
                "lead_pos_team": "A",  # the scorer runs the try
                "scoringPlay": True,
            },
            # lead play — its wp_before (0.70) is A's, so H's wp_after is its complement
            {"wp_before": 0.70, "wp_after": 0.70, "start.pos_team.id": "A", "end.pos_team.id": "A"},
        ],
    )
    out_score = calculate_wpa(df_score)
    # wp_after = 1 - lead_wp_before = 0.30
    assert out_score["wp_after"].to_list()[0] == pytest.approx(0.30)
    assert out_score["wpa"].to_list()[0] == pytest.approx(0.30 - 0.50)


def test_missing_wp_columns_raises_keyerror() -> None:
    """Absent WP point estimates -> KeyError (mirrors calculate_epa contract)."""
    df = pl.DataFrame({"game_id": ["G1"], "type.text": ["Pass Reception"]})
    with pytest.raises(KeyError):
        calculate_wpa(df)


def test_null_posteam_cannot_publish_a_loss_for_the_winner() -> None:
    """A null ``start.pos_team.id`` must not resolve the game-over branch.

    ``pos_score_diff_end`` is the END team's margin and is negated when ESPN's
    ``end.team`` differs from ``start.pos_team``.  A null posteam made that
    equality test False, so the margin was negated on a row with no possession
    team at all and the winner's final play published ``wp_after`` 0.0.  With the
    guard the margin goes null, no game-over branch fires, and the row keeps the
    model's own ``wp_after``; the home/away perspective columns -- which both took
    the defensive complement and stopped summing to 1 -- go null too.
    """
    df = _frame(
        "G1",
        [
            {
                "wp_before": 0.80,
                "wp_after": 0.80,
                "status_type_completed": True,
                "lead_play_type": None,  # no next play -> end-of-game branch
                "pos_score_diff_end": 4,  # the END team leads by 4
                "start.pos_team.id": None,  # ESPN dropped the possession team
                "end.pos_team.id": "H",
                "game_play_number": 1,
            },
        ],
    )
    out = calculate_wpa(df)
    assert out["wp_after"].to_list()[0] == pytest.approx(0.80)
    assert out["wpa"].to_list()[0] == pytest.approx(0.0)
    assert out["home_wp_after"].to_list()[0] is None
    assert out["away_wp_after"].to_list()[0] is None
    assert out["home_wp_before"].to_list()[0] is None
    assert out["away_wp_before"].to_list()[0] is None
    # a known posteam on the same row still resolves the winner to 1.0
    known = calculate_wpa(df.with_columns(pl.lit("H").alias("start.pos_team.id")))
    assert known["wp_after"].to_list()[0] == pytest.approx(1.0)
    assert known["home_wp_after"].to_list()[0] == pytest.approx(1.0)
    assert known["away_wp_after"].to_list()[0] == pytest.approx(0.0)
