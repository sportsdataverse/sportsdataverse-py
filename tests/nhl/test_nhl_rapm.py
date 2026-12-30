"""Offline tests for the shift-stint builder + skater xG RAPM (weighted sparse ridge)."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.nhl.nhl_rapm import build_design, build_stints, nhl_skater_rapm

FIX = Path(__file__).parent.parent / "fixtures" / "nhl_player_impact"
MODELS = FIX / "xg_models"


def _synthetic_shifts() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "game_id": [999, 999, 999, 999],
            "period": [1, 1, 1, 1],
            "game_seconds": [0, 0, 100, 200],
            "event_team": ["Buffalo Sabres", "New Jersey Devils", "Buffalo Sabres", "New Jersey Devils"],
            "ids_on": ["1, 2, 3", "4, 5, 6", "7", "8"],
            "ids_off": ["0", "0", "1", "4"],
        }
    ).with_columns(pl.col("game_id").cast(pl.Int64))


def _synthetic_scored() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "game_id": [999],
            "event_id": [1],
            "event_type": ["SHOT"],
            "game_seconds": [250],
            "event_team_abbr": ["BUF"],
            "home_abbr": ["BUF"],
            "away_abbr": ["NJD"],
            "strength_state": ["5v5"],
            "home_goalie_id": [111],
            "away_goalie_id": [222],
            "xg": [0.7],
        }
    ).with_columns(pl.col("game_id").cast(pl.Int64), pl.col("event_id").cast(pl.Int64))


def test_build_stints_names_a_team_it_cannot_abbreviate():
    from sportsdataverse.errors import SchemaDriftWarning

    shifts = pl.read_parquet(FIX / "shifts_sample.parquet")
    renamed = shifts.with_columns(pl.col("event_team").replace("Seattle Kraken", "Kraken"))
    with pytest.warns(SchemaDriftWarning, match=r"\['Kraken'\]") as caught:
        build_stints(renamed, _synthetic_scored())
    assert caught[0].filename == __file__


def test_build_stints_reads_montreals_2009_10_shifts():
    """82 charts of 2009-10 call the team "Canadiens Montreal": its skaters were left out of every stint.

    Observed 2026-12-26 on 2009020002 (MTL at TOR, overtime): 315.8 skater-minutes for Toronto, 316.7 for Montreal."""
    shifts = pl.read_parquet(FIX / "montreal_2009_10_shifts.parquet")
    assert "Canadiens Montreal" in shifts["event_team"].to_list()
    stints = build_stints(shifts, pl.read_parquet(FIX / "montreal_2009_10_pbp.parquet"))
    toronto, montreal = (
        stints.select((pl.col(side).list.len() * pl.col("duration")).sum() / 60).item()
        for side in ("home_ids", "away_ids")
    )
    assert toronto == pytest.approx(315.8, abs=0.1)
    assert montreal == pytest.approx(316.7, abs=0.1)


def test_build_stints_folds_two_changes_into_three_intervals():
    stints = build_stints(_synthetic_shifts(), _synthetic_scored())
    stints = stints.sort("start_s")
    assert stints.height == 3
    durations = stints["duration"].to_list()
    assert durations == [100, 100, 51]

    first, second, third = stints.to_dicts()
    assert sorted(first["home_ids"]) == [1, 2, 3]
    assert sorted(first["away_ids"]) == [4, 5, 6]
    assert sorted(second["home_ids"]) == [2, 3, 7]
    assert sorted(second["away_ids"]) == [4, 5, 6]
    assert sorted(third["home_ids"]) == [2, 3, 7]
    assert sorted(third["away_ids"]) == [5, 6, 8]

    # The single xG event (game_seconds=250, BUF/home) lands in the 3rd interval only.
    assert first["xgf_home"] in (0.0, None)
    assert second["xgf_home"] in (0.0, None)
    assert abs(third["xgf_home"] - 0.7) < 1e-9


def test_build_stints_as_of_truncates_later_intervals():
    stints = build_stints(_synthetic_shifts(), _synthetic_scored(), as_of=200)
    assert stints.height == 2
    assert stints["start_s"].max() < 200


def test_build_stints_as_of_prevents_leak_when_cutoff_falls_mid_stint():
    # as_of=225 falls strictly INSIDE the 3rd interval [200, 251) (it doesn't land on
    # an existing shift-chart boundary). The xG event at game_seconds=250 is >= as_of
    # and must NOT be counted in any retained interval -- regression test for a real
    # leakage bug where the as_of filter was only applied to the emitted `start_s`,
    # not to the xG aggregation window itself, letting future xG leak into a retained
    # pre-cutoff interval whenever the cutoff didn't align with a boundary.
    stints = build_stints(_synthetic_shifts(), _synthetic_scored(), as_of=225)
    assert stints.height > 0
    total_xgf_home = sum(s or 0.0 for s in stints["xgf_home"].to_list())
    assert total_xgf_home == 0.0, f"post-cutoff xG (0.7 @ t=250) leaked into a retained interval: {total_xgf_home}"


def test_build_stints_empty_shifts_returns_zero_row_frame():
    out = build_stints(pl.DataFrame(), _synthetic_scored())
    assert out.height == 0


def test_build_stints_eventless_interval_keeps_the_previous_state():
    # 773 of the NHL sample's 1,241 intervals hold no event (line-change transients); they read a null
    # strength_state and fell out of every strength filter: 2,424 of 10,803 s, 5v5 time 6,744 s and its
    # xG rate 3.50/60. They now carry the latest strength and goalies, except where a goalie came on or
    # went off at the boundary, or the skater counts changed under the label: 55 intervals (170 s) stay null.
    from sportsdataverse.nhl.nhl_xg import nhl_xg

    shifts = pl.read_parquet(FIX / "shifts_sample.parquet")
    scored = nhl_xg(pl.read_parquet(FIX / "pbp_sample.parquet"), model_dir=str(MODELS))
    stints = build_stints(shifts, scored).sort("game_id", "start_s")
    assert stints.height == 1241 and stints["duration"].sum() == 10803
    assert stints.filter(pl.col("strength_state").is_null())["duration"].sum() == 170
    s5 = stints.filter(pl.col("strength_state") == "5v5")
    assert s5["duration"].sum() == 8687
    assert (s5["xgf_home"] + s5["xgf_away"]).sum() * 3600 / (2 * s5["duration"].sum()) == pytest.approx(
        2.717, abs=0.002
    )
    # an eventless interval carries each state column's value at the latest event before it
    state = {"strength_state": "strength_state", "home_goalie": "home_goalie_id", "away_goalie": "away_goalie_id"}
    stints = stints.with_row_index("_i")
    with_event = (
        stints.join(scored.select("game_id", s="game_seconds"), on="game_id")
        .filter((pl.col("s") >= pl.col("start_s")) & (pl.col("s") <= pl.col("end_s")))["_i"]
        .unique()
    )
    eventless = stints.filter(~pl.col("_i").is_in(with_event.implode()))
    assert eventless.height == 773
    eventless = eventless.filter(pl.col("strength_state").is_not_null()).with_columns(key=pl.col("start_s") - 1)
    assert eventless.height == 718
    for out_col, ev_col in state.items():
        ev = (  # the play-by-play order breaks ties within a second
            scored.select("game_id", "game_seconds", latest=ev_col)
            .drop_nulls("latest")
            .unique(["game_id", "game_seconds"], keep="last", maintain_order=True)
        )
        got = eventless.sort("key").join_asof(
            ev.sort("game_seconds"), left_on="key", right_on="game_seconds", by="game_id", strategy="backward"
        )
        assert got.filter(pl.col(out_col).ne_missing(pl.col("latest"))).is_empty(), out_col
    goalie_skating = stints.filter(
        pl.col("home_ids").list.contains(pl.col("home_goalie"))
        | pl.col("away_ids").list.contains(pl.col("away_goalie"))
    )
    assert goalie_skating.is_empty()


def test_build_stints_eventless_goalie_pull_is_not_carried():
    # The home goalie (111) is pulled at t=100 with no event until t=250: carrying the 5v5 state across
    # that boundary would label six skaters 5v5, so the eventless interval stays null.
    shifts = pl.DataFrame(
        {
            "game_id": [999] * 4,
            "period": [1] * 4,
            "game_seconds": [0, 0, 100, 200],
            "event_team": ["Buffalo Sabres", "New Jersey Devils", "Buffalo Sabres", "New Jersey Devils"],
            "ids_on": ["1, 2, 3, 4, 5, 111", "6, 7, 8, 9, 10, 222", "12", "13"],
            "ids_off": ["0", "0", "111", "6"],
        }
    ).with_columns(pl.col("game_id").cast(pl.Int64))
    scored = pl.concat([_synthetic_scored().with_columns(game_seconds=pl.lit(50, dtype=pl.Int64)), _synthetic_scored()])
    scored = scored.with_columns(
        home_goalie_id=pl.Series([111, None], dtype=pl.Int64), strength_state=pl.Series(["5v5", "6v5"])
    )
    first, pulled, last = build_stints(shifts, scored).sort("start_s").to_dicts()
    assert (first["strength_state"], first["home_goalie"]) == ("5v5", 111)
    assert pulled["strength_state"] is None and pulled["home_goalie"] is None
    assert len(pulled["home_ids"]) == 6 and 111 not in pulled["home_ids"]
    # the away goalie stayed on: named from the chart, never fitted as a skater
    assert pulled["away_goalie"] == 222 and pulled["away_ids"] == [6, 7, 8, 9, 10]
    assert last["strength_state"] == "6v5"


def test_build_stints_eventless_penalty_expiry_is_not_carried():
    # A home penalty ends at t=100 (a fifth skater comes on) with no event until t=250: carrying the 4v5
    # label would count 5v5 time as special teams, so the eventless interval stays null.
    shifts = pl.DataFrame(
        {
            "game_id": [999] * 4,
            "period": [1] * 4,
            "game_seconds": [0, 0, 100, 200],
            "event_team": ["Buffalo Sabres", "New Jersey Devils", "Buffalo Sabres", "New Jersey Devils"],
            "ids_on": ["1, 2, 3, 4, 111", "6, 7, 8, 9, 10, 222", "5", "13"],
            "ids_off": ["0", "0", "0", "6"],
        }
    ).with_columns(pl.col("game_id").cast(pl.Int64))
    scored = pl.concat([_synthetic_scored().with_columns(game_seconds=pl.lit(50, dtype=pl.Int64)), _synthetic_scored()])
    scored = scored.with_columns(strength_state=pl.Series(["4v5", "5v5"]))
    first, expired, last = build_stints(shifts, scored).sort("start_s").to_dicts()
    assert first["strength_state"] == "4v5"
    assert expired["strength_state"] is None and expired["home_goalie"] == 111
    assert last["strength_state"] == "5v5"


def test_build_stints_as_of_clips_a_straddling_stint():
    stints = build_stints(_synthetic_shifts(), _synthetic_scored(), as_of=150)
    assert stints["end_s"].to_list() == [100, 150]
    assert stints["duration"].to_list() == [100, 50]


def test_build_design_two_rows_per_stint_weighted_by_duration():
    stints = pl.DataFrame(
        {
            "game_id": [1, 1],
            "period": [1, 1],
            "start_s": [0, 100],
            "end_s": [100, 220],
            "duration": [100, 120],
            "home_ids": [[10, 11], [10, 12]],
            "away_ids": [[20, 21], [20, 21]],
            "home_goalie": [None, None],
            "away_goalie": [None, None],
            "strength_state": ["5v5", "5v5"],
            "xgf_home": [1.0, 1.2],
            "xgf_away": [0.5, 0.6],
        }
    )
    X, y, w, player_index = build_design(stints)
    assert X.shape[0] == 4  # two rows (home-attacking, away-attacking) per stint
    assert len(y) == 4
    assert w.tolist() == [100, 100, 120, 120]
    assert set(player_index) == {10, 11, 12, 20, 21}


def test_nhl_skater_rapm_recovers_dominant_skater_ordering():
    # Skater 999 is always on the ice (both teams' stints) whenever xGF is high,
    # regardless of teammates -- the ridge should rank them highest offensively.
    rng_ids_a = [1, 2, 999]
    rng_ids_b = [3, 4, 999]
    stints = pl.DataFrame(
        {
            "game_id": [1, 1, 1, 1],
            "period": [1, 1, 1, 1],
            "start_s": [0, 100, 200, 300],
            "end_s": [100, 200, 300, 400],
            "duration": [100, 100, 100, 100],
            "home_ids": [rng_ids_a, rng_ids_b, [5, 6, 7], [8, 9, 10]],
            "away_ids": [[50, 51, 52], [50, 51, 52], [50, 51, 52], [50, 51, 52]],
            "home_goalie": [None, None, None, None],
            "away_goalie": [None, None, None, None],
            "strength_state": ["5v5", "5v5", "5v5", "5v5"],
            "xgf_home": [3.0, 3.0, 0.2, 0.2],
            "xgf_away": [0.1, 0.1, 0.1, 0.1],
        }
    )
    rapm = nhl_skater_rapm(pl.DataFrame(), pl.DataFrame(), _stints=stints, lam=10.0)
    top = rapm.sort("xg_rapm_off", descending=True).head(1)
    assert top["player_id"][0] == 999


def test_nhl_skater_rapm_defense_is_signed_as_suppression():
    # Defender 999 is on the home ice for half the stints, and the away team's xGF collapses
    # whenever they are: suppression must come out POSITIVE in xg_rapm_def (WAR's replacement
    # level, ImpactConfig.replacement_rapm, assumes that sign).
    stints = pl.DataFrame(
        {
            "game_id": [1] * 4,
            "period": [1] * 4,
            "start_s": [0, 100, 200, 300],
            "end_s": [100, 200, 300, 400],
            "duration": [100] * 4,
            "home_ids": [[1, 2, 999], [3, 4, 999], [1, 2, 5], [3, 4, 5]],
            "away_ids": [[50, 51, 52]] * 4,
            "home_goalie": [None] * 4,
            "away_goalie": [None] * 4,
            "strength_state": ["5v5"] * 4,
            "xgf_home": [0.5] * 4,
            "xgf_away": [0.1, 0.1, 3.0, 3.0],
        }
    )
    rapm = nhl_skater_rapm(pl.DataFrame(), pl.DataFrame(), _stints=stints, lam=10.0)
    d = dict(zip(rapm["player_id"].to_list(), rapm["xg_rapm_def"].to_list()))
    assert d[999] > 0 > d[5]


def test_nhl_skater_rapm_empty_input_returns_zero_row_frame():
    out = nhl_skater_rapm(pl.DataFrame(), pl.DataFrame())
    assert out.height == 0
    assert set(out.columns) == {"player_id", "xg_rapm_off", "xg_rapm_def", "xg_rapm", "toi_minutes"}


def test_cv_folds_hold_out_whole_games_deterministically():
    from sportsdataverse.nhl.nhl_rapm import _cv_folds

    # 7 games, two rows per stint, games interleaved and unsorted.
    groups = np.repeat(np.array([30, 10, 70, 20, 10, 60, 50, 40, 30]), 2)
    folds = _cv_folds(groups)
    assert len(folds) == 5
    # Every row once, and each game's rows all in one fold.
    assert sorted(np.concatenate(folds).tolist()) == list(range(len(groups)))
    for f in folds:
        others = np.concatenate([g for g in folds if g is not f])
        assert not set(groups[f]) & set(groups[others])
    # fold = (dense rank of game_id - 1) mod 5: 10->0, 20->1, 30->2, 40->3, 50->4, 60->0, 70->1.
    assert set(groups[folds[0]]) == {10, 60}
    assert set(groups[folds[1]]) == {20, 70}
    assert set(groups[folds[2]]) == {30}
    assert _cv_folds(groups)[3].tolist() == folds[3].tolist()


def test_cv_folds_fall_back_to_stints_within_one_game():
    from sportsdataverse.nhl.nhl_rapm import _cv_folds

    folds = _cv_folds(np.repeat(np.array([5, 5, 5]), 2))
    # Three stints of one game: k = 3, a stint's two rows stay together.
    assert [f.tolist() for f in folds] == [[0, 1], [2, 3], [4, 5]]
    assert _cv_folds(np.array([5, 5])) == []
    assert _cv_folds(np.array([5])) == []


def _multi_game_stints() -> pl.DataFrame:
    # Six games, three stints each; one zero-duration stint (dropped by build_design) in game 3.
    rows = []
    for g in (6, 1, 3, 5, 2, 4):
        for k in range(3):
            rows.append(
                {
                    "game_id": g,
                    "period": 1,
                    "start_s": 100 * k,
                    "end_s": 100 * k + (0 if (g, k) == (3, 1) else 90),
                    "duration": 0 if (g, k) == (3, 1) else 90,
                    "home_ids": [10 * g + k, 10 * g + k + 1],
                    "away_ids": [500 + g, 600 + k],
                    "home_goalie": None,
                    "away_goalie": None,
                    "strength_state": "5v5",
                    "xgf_home": 1.0 + 0.1 * k,
                    "xgf_away": 0.5 + 0.05 * g,
                }
            )
    return pl.DataFrame(rows)


def test_design_groups_align_with_build_design_rows():
    from sportsdataverse.nhl.nhl_rapm import _design_groups

    stints = _multi_game_stints()
    X, _, _, _ = build_design(stints)
    groups = _design_groups(stints)
    assert len(groups) == X.shape[0]
    kept = stints.filter(pl.col("duration") > 0)["game_id"].to_list()
    assert groups[0::2].tolist() == kept and groups[1::2].tolist() == kept


def test_nhl_skater_rapm_cv_holds_out_whole_games(monkeypatch):
    import sportsdataverse.nhl.nhl_rapm as m

    seen = []
    real = m._cv_folds

    def spy(groups):
        folds = real(groups)
        seen.append((np.asarray(groups), folds))
        return folds

    monkeypatch.setattr(m, "_cv_folds", spy)
    stints = _multi_game_stints()
    nhl_skater_rapm(pl.DataFrame(), pl.DataFrame(), _stints=stints)
    assert len(seen) == 1
    _, folds = seen[0]
    assert len(folds) == 5
    # Check against the stints' real game ids, not the groups the CV was handed.
    game = np.repeat(stints.filter(pl.col("duration") > 0)["game_id"].to_numpy(), 2)
    for f in folds:
        others = np.concatenate([g for g in folds if g is not f])
        assert not set(game[f]) & set(game[others])


def test_cv_select_lambda_rejects_misaligned_groups():
    from sportsdataverse.nhl.nhl_rapm import _cv_select_lambda

    X, y, w, _ = build_design(_multi_game_stints())
    with pytest.raises(ValueError, match="groups for"):
        _cv_select_lambda(X, y, w, [10.0, 100.0], groups=np.arange(X.shape[0] - 2))


def test_build_stints_takes_team_names_from_rows_it_does_not_read_as_events():
    # A cutoff with no event before it: the teams still come from the game's rows, so the
    # interval keeps its players and only the xG, goalies and strength are unknown.
    events = pl.read_parquet(FIX / "events_with_changes.parquet").with_columns(xg=pl.lit(1.0))
    shifts = pl.read_parquet(FIX / "shifts_with_changes.parquet")
    first = events.filter(pl.col("event_type").ne_missing("CHANGE"))["game_seconds"].sort().unique()
    cutoff = 1
    late = events.filter((pl.col("event_type") == "CHANGE") | (pl.col("game_seconds") > cutoff))
    assert first.len() > 0 and late.height < events.height
    stints = build_stints(shifts, late, as_of=cutoff)
    assert stints.height > 0 and stints["end_s"].max() <= cutoff
    assert stints.filter((pl.col("home_ids").list.len() == 0) | (pl.col("away_ids").list.len() == 0)).is_empty()
    assert stints["xgf_home"].sum() == 0.0 and stints["xgf_away"].sum() == 0.0


def test_build_stints_ignores_line_change_rows():
    # 486 of this game's 766 rows are line changes. Their goalie and strength describe a moment mid-change:
    # read as events, they labelled skaters-on-ice wrongly for more of the game.
    events = pl.read_parquet(FIX / "events_with_changes.parquet").with_columns(xg=pl.lit(0.0))
    shifts = pl.read_parquet(FIX / "shifts_with_changes.parquet")
    changes = pl.col("event_type") == "CHANGE"
    assert events.filter(changes).height == 486
    stints = build_stints(shifts, events)
    assert stints.height > 0
    assert stints.equals(build_stints(shifts, events.filter(~changes)))
    # the strength label names the skaters on the ice for 96.3% of the game, 91.8% when the changes were read
    n_home, n_away = pl.col("home_ids").list.len(), pl.col("away_ids").list.len()
    named = pl.col("strength_state") == pl.format("{}v{}", n_home, n_away)
    named |= pl.col("strength_state") == pl.format("{}v{}", n_away, n_home)
    assert stints.filter(named)["duration"].sum() / stints["duration"].sum() == pytest.approx(0.9625, abs=1e-4)


def test_compact_line_changes_preserve_montreal_stints():
    shifts = pl.read_parquet(FIX / "montreal_2009_10_shifts.parquet")
    pbp = pl.read_parquet(FIX / "montreal_2009_10_pbp.parquet")
    compact = shifts.with_columns(pl.col("ids_on", "ids_off").str.replace_all(", ", ","))
    assert not compact.equals(shifts)
    assert build_stints(compact, pbp).equals(build_stints(shifts, pbp))
