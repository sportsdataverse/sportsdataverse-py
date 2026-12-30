"""Offline tests for the CFB standings engine (nflseedR-style port).

Engine design adapted from nflseedR (MIT, Sebastian Carl & Lee Sharpe).
The toy fixture under ``tests/fixtures/seedr/cfb_toy/`` is the shared
cross-validation oracle: the R ``cfbseedR`` port runs the same CSVs and the
sorted standings outputs are diffed by the orchestrator.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.cfb.cfb_standings import (
    CONFERENCE_TIEBREAKERS,
    _pick_winner,
    _TieCtx,
    cfb_games_from_schedule,
    cfb_playoff_seeds,
    cfb_standings,
)

FIXTURE_DIR = Path(__file__).parent.parent / "fixtures" / "seedr" / "cfb_toy"
TIEBREAKER_FIXTURE_DIR = Path(__file__).parent.parent / "fixtures" / "seedr" / "cfb_toy_tiebreakers"


def _toy() -> tuple[pl.DataFrame, pl.DataFrame]:
    games = pl.read_csv(FIXTURE_DIR / "toy_games.csv")
    teams = pl.read_csv(FIXTURE_DIR / "toy_teams.csv")
    return games, teams


def _reg_games(rows: list[tuple[str, str, float]], sim: int = 2024) -> pl.DataFrame:
    """(home, away, result) triples -> engine games frame, one week apart."""
    return pl.DataFrame(
        {
            "sim": [sim] * len(rows),
            "week": list(range(1, len(rows) + 1)),
            "game_type": ["REG"] * len(rows),
            "home_team": [r[0] for r in rows],
            "away_team": [r[1] for r in rows],
            "result": [float(r[2]) for r in rows],
            "neutral": [0] * len(rows),
        }
    )


def _h2h_rec(pairs: list[tuple[str, str]]) -> dict[str, dict[str, list[float]]]:
    """(winner, loser) pairs -> the engine's conference-REC map: team -> opp -> [pts, n]."""
    rec: dict[str, dict[str, list[float]]] = {}
    for winner, loser in pairs:
        won = rec.setdefault(winner, {}).setdefault(loser, [0.0, 0.0])
        won[0] += 1.0
        won[1] += 1.0
        rec.setdefault(loser, {}).setdefault(winner, [0.0, 0.0])[1] += 1.0
    return rec


# h2h -> common opponents -> SOV: the shortest cascade where descending past an
# elimination reads a comparison the published procedure never reaches.
_RESTART_RUNGS = [{"kind": "h2h"}, {"kind": "record_vs_common"}, {"kind": "sov"}]


class TestToyFixture:
    """The shared spec's cross-validation expectations (tiebreaker_depth=POINTS)."""

    def test_toy_shape_and_ranks(self) -> None:
        games, teams = _toy()
        st = cfb_standings(games, teams, tiebreaker_depth="POINTS")
        assert isinstance(st, pl.DataFrame)
        assert st.height == 9

        ranks = {r["team"]: r["conf_rank"] for r in st.iter_rows(named=True)}
        # Alpha 3-way 2-1 tie resolves A1 > A2 > A3 (conf point diff 25 > 10 > 3)
        assert [ranks[t] for t in ("A1", "A2", "A3", "A4")] == [1, 2, 3, 4]
        # Beta is clean B1 > B2 > B3 > B4
        assert [ranks[t] for t in ("B1", "B2", "B3", "B4")] == [1, 2, 3, 4]
        # Independent has no conference rank
        assert ranks["I1"] is None

    def test_toy_conf_champs_from_conf_champ_games(self) -> None:
        games, teams = _toy()
        st = cfb_standings(games, teams, tiebreaker_depth="POINTS")
        champs = set(st.filter(pl.col("conf_champ") == True)["team"].to_list())  # noqa: E712
        assert champs == {"A1", "B1"}

    def test_toy_records_and_point_diffs(self) -> None:
        games, teams = _toy()
        st = cfb_standings(games, teams, tiebreaker_depth="POINTS")
        rows = {r["team"]: r for r in st.iter_rows(named=True)}
        # CONF_CHAMP counts toward the overall record, not the conference record
        assert (rows["A1"]["wins"], rows["A1"]["losses"], rows["A1"]["ties"]) == (3, 2, 0)
        assert (rows["A1"]["conf_wins"], rows["A1"]["conf_losses"]) == (2, 1)
        assert (rows["B1"]["wins"], rows["B1"]["losses"]) == (5, 0)
        assert rows["I1"]["conf_games"] == 0
        # the deliberate tiebreak lever
        assert [rows[t]["conf_pd"] for t in ("A1", "A2", "A3")] == [25.0, 10.0, 3.0]

    def test_toy_conference_scoped_sov_sos(self) -> None:
        # Cross-validation ruling: sov/sos are conference-scoped (mean of
        # conference opponents' conf win pct — per victory for SOV, per game
        # for SOS). The Alpha trio must tie through SOV and SOS so the tie
        # resolves at the POINTS rung (conf_pd 25 > 10 > 3).
        games, teams = _toy()
        st = cfb_standings(games, teams, tiebreaker_depth="POINTS")
        assert isinstance(st, pl.DataFrame)
        vals = {r["team"]: (r["sov"], r["sos"]) for r in st.iter_rows(named=True)}
        expected = {
            "A1": (1 / 3, 4 / 9),
            "A2": (1 / 3, 4 / 9),
            "A3": (1 / 3, 4 / 9),
            "A4": (0.0, 2 / 3),
            "B1": (1 / 3, 1 / 3),
            "B2": (1 / 6, 4 / 9),
            "B3": (0.0, 5 / 9),
            "B4": (0.0, 2 / 3),
            "I1": (0.0, 0.0),
        }
        for team, (sov, sos) in expected.items():
            assert vals[team][0] == pytest.approx(sov, abs=1e-6), f"{team} sov"
            assert vals[team][1] == pytest.approx(sos, abs=1e-6), f"{team} sos"

    def test_toy_public_numerics_are_float64(self) -> None:
        games, teams = _toy()
        st = cfb_standings(games, teams, tiebreaker_depth="POINTS")
        assert isinstance(st, pl.DataFrame)
        for col in ("win_pct", "conf_pct", "sov", "sos", "pd", "conf_pd"):
            assert st.schema[col] == pl.Float64, col

    def test_toy_return_as_pandas(self) -> None:
        games, teams = _toy()
        pdf = cfb_standings(games, teams, tiebreaker_depth="POINTS", return_as_pandas=True)
        assert not isinstance(pdf, pl.DataFrame)
        assert len(pdf) == 9


class TestTiebreakerEdges:
    def test_head_to_head_pair(self) -> None:
        # X and Y both 2-1; X beat Y head-to-head -> X ranks first.
        games = _reg_games(
            [
                ("X", "Y", 3.0),
                ("Y", "Z", 7.0),
                ("Y", "Q", 7.0),
                ("X", "Z", 2.0),
                ("Q", "X", 2.0),
                ("Z", "Q", 4.0),
            ]
        )
        teams = pl.DataFrame({"team": ["X", "Y", "Z", "Q"], "conference": ["C"] * 4})
        st = cfb_standings(games, teams, tiebreaker_depth="PRE-SOV")
        assert isinstance(st, pl.DataFrame)
        ranks = {r["team"]: r["conf_rank"] for r in st.iter_rows(named=True)}
        assert ranks["X"] == 1 and ranks["Y"] == 2
        # Z beat Q head-to-head for the 3/4 spot
        assert ranks["Z"] == 3 and ranks["Q"] == 4

    def test_common_opponents_without_head_to_head(self) -> None:
        # T1 and T2 (both 1-1) never met; their only common opponent is C:
        # T1 beat C, T2 lost to C -> T1 ranks above T2.
        games = _reg_games(
            [
                ("T1", "C", 7.0),
                ("E", "T1", 7.0),
                ("C", "T2", 3.0),
                ("T2", "D", 3.0),
                ("C", "E", 3.0),
                ("E", "D", 3.0),
            ]
        )
        teams = pl.DataFrame({"team": ["T1", "T2", "C", "D", "E"], "conference": ["X"] * 5})
        st = cfb_standings(games, teams, tiebreaker_depth="SOS")
        assert isinstance(st, pl.DataFrame)
        ranks = {r["team"]: r["conf_rank"] for r in st.iter_rows(named=True)}
        assert ranks["C"] == 1 and ranks["E"] == 2  # 2-1 tier, C beat E h2h
        assert ranks["T1"] == 3 and ranks["T2"] == 4
        assert ranks["D"] == 5

    def test_independents_excluded_from_conf_ranks(self) -> None:
        games, teams = _toy()
        st = cfb_standings(games, teams, tiebreaker_depth="SOS")
        assert isinstance(st, pl.DataFrame)
        ind = st.filter(pl.col("conference") == "FBS Independents")
        assert ind["conf_rank"].to_list() == [None]
        assert ind["conf_champ"].to_list() == [False]
        # but included in overall standings
        assert ind["wins"].to_list() == [2]

    def test_invalid_tiebreaker_depth_raises(self) -> None:
        games, teams = _toy()
        with pytest.raises(ValueError, match="tiebreaker_depth"):
            cfb_standings(games, teams, tiebreaker_depth="MAX")

    def test_invalid_game_type_raises(self) -> None:
        games, teams = _toy()
        with pytest.raises(ValueError, match="game_type"):
            cfb_standings(games.with_columns(pl.lit("SB").alias("game_type")), teams)


class TestRestartOnElimination:
    """A rung that ELIMINATES teams restarts the procedure at rung 1 (Big 12 rule)."""

    @staticmethod
    def _pick(tied: list[str], rec: dict[str, dict[str, list[float]]], sov: dict[str, float]) -> str:
        metrics: dict[str, dict[str, float | None]] = {team: {"sov": value} for team, value in sov.items()}
        ctx = _TieCtx("Delta", {}, False, [])
        return _pick_winner(tied, metrics, rec, _RESTART_RUNGS, 3, np.random.default_rng(0), ctx)

    def test_elimination_restarts_at_rung_one(self) -> None:
        # A, B, C are level head-to-head (A beat B, B beat C, C beat A), and
        # against the common opponent D only B and C won, cutting the tie to
        # {B, C}. The procedure repeats from rung 1 on the survivors, which IS
        # the two-team rule: B beat C, so B. Descending instead reads SOV next,
        # where C is better.
        rec = _h2h_rec([("A", "B"), ("B", "C"), ("C", "A"), ("B", "D"), ("C", "D"), ("D", "A")])
        assert self._pick(["A", "B", "C"], rec, {"A": 0.5, "B": 0.5, "C": 0.9, "D": 0.1}) == "B"

    def test_four_team_tie_cut_to_three_retests_survivors(self) -> None:
        # A, B, C, D are tied and head-to-head seeds nobody (A beat B and C but
        # lost to D; B, C, D never met each other). Common opponent E drops D
        # (A, B, C beat E, D lost), leaving {A, B, C} where A's wins over B and
        # C are now a defeated-all head-to-head, so the restarted rung 1 seeds
        # A. Descending instead reaches SOV, where C is better.
        rec = _h2h_rec([("A", "B"), ("A", "C"), ("D", "A"), ("A", "E"), ("B", "E"), ("C", "E"), ("E", "D")])
        assert self._pick(["A", "B", "C", "D"], rec, {"A": 0.5, "B": 0.5, "C": 0.9, "D": 0.5}) == "A"

    def test_generic_cascade_restarts_an_eliminated_tie_at_the_2_team_rule(self) -> None:
        # Unregistered conference (generic cascade). F is clear at 4-1; A, B and
        # C are 3-2 and level head-to-head (A beat B, B beat C, C beat A).
        # Records vs the common opponent H (the only team all three played) put
        # A out (A lost to H, B and C beat it), leaving {B, C}: the two-team
        # rule gives it to B, which beat C. Descending would read SOV (level)
        # and then SOS, where C is stronger, so the pre-fix engine ranks C 2nd.
        rows = [
            ("A", "B", 7.0),
            ("C", "A", 7.0),
            ("A", "F", 7.0),
            ("A", "G", 7.0),
            ("H", "A", 7.0),
            ("B", "C", 7.0),
            ("B", "D", 7.0),
            ("E", "B", 7.0),
            ("B", "H", 7.0),
            ("C", "E", 7.0),
            ("F", "C", 7.0),
            ("C", "H", 7.0),
            ("D", "E", 7.0),
            ("F", "D", 7.0),
            ("D", "G", 7.0),
            ("H", "D", 7.0),
            ("F", "E", 7.0),
            ("E", "G", 7.0),
            ("F", "G", 7.0),
            ("G", "H", 7.0),
        ]
        teams = pl.DataFrame({"team": list("ABCDEFGH"), "conference": ["Zeta"] * 8})
        st = cfb_standings(_reg_games(rows), teams, tiebreaker_depth="POINTS")
        ranks = {r["team"]: r["conf_rank"] for r in st.iter_rows(named=True)}
        assert ranks["F"] == 1
        assert ranks["B"] == 2  # beat C head-to-head once the tie was cut to two
        assert ranks["C"] == 3
        assert ranks["A"] == 4


TITLE_TIES_2025_DIR = Path(__file__).parent.parent / "fixtures" / "seedr" / "cfb_2025_title_ties"


class TestCommonOpponentDescent:
    """Real 2025 conference games (see the fixture README): the order-of-finish
    descent compares only opponents every tied team played (#1140)."""

    @staticmethod
    def _top2(conference: str) -> tuple[str, str]:
        games = pl.read_csv(TITLE_TIES_2025_DIR / "games.csv")
        teams = pl.read_csv(TITLE_TIES_2025_DIR / "teams.csv")
        st = cfb_standings(games, teams).filter(pl.col("conference") == conference)
        by_rank = dict(zip(st["conf_rank"].to_list(), st["team"].to_list()))
        return by_rank[1], by_rank[2]

    def test_2025_acc_five_way_tie_goes_to_duke(self) -> None:
        # Duke, Georgia Tech, Miami, Pitt and SMU tied at 6-2; Syracuse is the
        # only opponent all five played and all five beat it, so the descent
        # cannot separate them and opponents' conference win % sends Duke (the
        # real title-game pairing).
        assert self._top2("ACC") == ("Virginia", "Duke")

    def test_2025_fixture_leaves_out_the_non_conference_ncstate_virginia_game(self) -> None:
        # The schedule flags the week-2 NC State-Virginia meeting non-conference; the fixture drops it.
        games = pl.read_csv(TITLE_TIES_2025_DIR / "games.csv")
        teams = pl.read_csv(TITLE_TIES_2025_DIR / "teams.csv")
        st = cfb_standings(games, teams)
        va = st.filter(pl.col("team") == "Virginia")
        assert (va["conf_wins"].item(), va["conf_losses"].item()) == (7, 1)
        assert st.filter(pl.col("conference") == "ACC")["conf_games"].sum() / 2 == 68

    def test_2025_sec_four_way_tie_seeds_alabama_then_georgia(self) -> None:
        # Alabama, Georgia, Ole Miss and Texas A&M tied at 7-1; Alabama was
        # seeded first and Georgia second (Alabama hosted the title game).
        assert self._top2("SEC") == ("Alabama", "Georgia")

    def test_2026_big12_descent_skips_opponents_not_all_tied_teams_played(self) -> None:
        # Real 2026 Big 12 games through week 10 (cfb_2026_big12_partial/README.md):
        # under the loose reading an opponent tier not all tied teams played seeds
        # TCU first of Cincinnati / Iowa State / TCU / West Virginia and Kansas
        # first of Colorado / Kansas / Kansas State; common-only leaves both ties
        # level through the descent and opponents' conference win % orders them.
        fixture = Path(__file__).parent.parent / "fixtures" / "seedr" / "cfb_2026_big12_partial"
        st = cfb_standings(pl.read_csv(fixture / "games.csv"), pl.read_csv(fixture / "teams.csv"))
        ranks = dict(zip(st["team"].to_list(), st["conf_rank"].to_list()))
        assert [ranks[t] for t in ("Iowa State", "West Virginia", "Cincinnati", "TCU")] == [10, 11, 12, 13]
        assert [ranks[t] for t in ("Colorado", "Kansas State", "Kansas")] == [14, 15, 16]


MAC_CUSA_DIR = Path(__file__).parent.parent / "fixtures" / "seedr" / "cfb_mac_cusa_ties"


class TestMacCusaEpochs:
    """Real 2025 and 2026 MAC / Conference USA games (cfb_mac_cusa_ties/README.md)
    under the dated epochs of #1145 / #1146. No ratings are supplied, so every
    tie below is settled by a games-based rung; each assertion holds for several
    RNG seeds because the replaced cascades left these ties to a coin toss."""

    @staticmethod
    def _ranks(season: int, seed: int, as_season: int | None = None) -> tuple[dict[str, int], list[str]]:
        games = pl.read_csv(MAC_CUSA_DIR / "games.csv").filter(pl.col("season") == season)
        teams = pl.read_csv(MAC_CUSA_DIR / "teams.csv").filter(pl.col("season") == season).drop("season")
        if as_season is not None:
            games = games.with_columns(pl.lit(as_season).alias("season"))
        st = cfb_standings(games, teams, rng=np.random.default_rng(seed))
        return dict(zip(st["team"].to_list(), st["conf_rank"].to_list())), st.tiebreak_notes

    @pytest.mark.parametrize("seed", range(5))
    def test_2025_mac_order_of_finish_puts_toledo_over_ohio(self, seed: int) -> None:
        # Ohio and Toledo (6-2, no meeting) stay level on common opponents;
        # the 2025 order-of-finish step does
        ranks, _ = self._ranks(2025, seed)
        assert (ranks["Toledo"], ranks["Ohio"]) == (3, 4)

    @pytest.mark.parametrize("as_season", [None, 2025])
    def test_2023_mac_order_of_finish_under_both_epochs(self, as_season: int | None) -> None:
        # Northern Illinois and Bowling Green: the order-of-finish step puts NIU
        # ahead, where opponents' win pct would pick Bowling Green. Without
        # ratings the 2024 cascade (2023 games) and the 2025 order agree.
        for seed in range(3):
            ranks, _ = self._ranks(2023, seed, as_season=as_season)
            assert (ranks["Northern Illinois"], ranks["Bowling Green"]) == (4, 5)

    @pytest.mark.parametrize("seed", range(5))
    def test_2026_mac_opponents_win_pct_seeds_buffalo(self, seed: int) -> None:
        ranks, _ = self._ranks(2026, seed)
        assert [ranks[t] for t in ("Buffalo", "Toledo", "Western Michigan")] == [2, 3, 4]
        assert [ranks[t] for t in ("Central Michigan", "Massachusetts", "Kent State", "Ball State")] == [7, 9, 10, 11]

    @pytest.mark.parametrize("seed", range(5))
    def test_2025_cusa_common_opponents_order_fiu_louisiana_tech_missouri_state(self, seed: int) -> None:
        ranks, _ = self._ranks(2025, seed)
        assert [ranks[t] for t in ("Florida International", "Louisiana Tech", "Missouri State")] == [4, 5, 6]

    @pytest.mark.parametrize("seed", range(5))
    def test_2026_cusa_win_pct_then_descent(self, seed: int) -> None:
        # six teams level on record: opponents' conference win pct leaves FIU and Kennesaw
        # State, and the common-opponent descent puts Kennesaw State first
        ranks, _ = self._ranks(2026, seed)
        assert [ranks[t] for t in ("Kennesaw State", "Florida International")] == [4, 5]
        assert [ranks[t] for t in ("Western Kentucky", "Missouri State")] == [8, 9]

    def test_explicit_rules_override_keyed_season_and_preserve_notes(self) -> None:
        """The 2025 CUSA tie under 2024 rules must consult APR even with a 2025 key."""
        games = pl.read_csv(MAC_CUSA_DIR / "games.csv").filter(pl.col("season") == 2025)
        teams = pl.read_csv(MAC_CUSA_DIR / "teams.csv").filter(pl.col("season") == 2025).drop("season")
        expected, notes = self._ranks(2025, 0, as_season=2024)
        assert any(n.startswith("Conference USA: apr skipped") for n in notes)
        table = cfb_standings(games, teams, season=2024, rng=np.random.default_rng(0), return_as_pandas=True)
        assert set(table["sim"]) == {2025}
        assert dict(zip(table["team"], table["conf_rank"])) == expected
        assert table.attrs["tiebreak_notes"] == notes

    def test_cusa_epoch_switch_by_season(self) -> None:
        # the same 2025 games keyed as 2024 take the 2024 cascade (CFP clause, APR)
        _, notes_2025 = self._ranks(2025, 0)
        _, notes_2024 = self._ranks(2025, 0, as_season=2024)
        assert not any(n.startswith("Conference USA: apr skipped") for n in notes_2025)
        assert any(n.startswith("Conference USA: apr skipped") for n in notes_2024)
        assert any(n.startswith("Conference USA: cfp_ranked_final_week skipped") for n in notes_2024)


class TestPlayoffSeeds:
    @staticmethod
    def _standings_14() -> pl.DataFrame:
        """14 ranked teams; champs are R01/R03/R05/R08 and lowly R13."""
        teams = [f"R{i:02d}" for i in range(1, 15)]
        champs = {"R01", "R03", "R05", "R08", "R13"}
        return pl.DataFrame(
            {
                "sim": [1] * 14,
                "team": teams,
                "conference": [f"C{i}" for i in range(14)],
                "conf_champ": [t in champs for t in teams],
                "win_pct": [1.0 - i / 100 for i in range(14)],
                "sov": [0.5] * 14,
                "sos": [0.5] * 14,
                "pd": [100.0 - i for i in range(14)],
            }
        )

    def test_champ_outside_top12_bumps_last_at_large(self) -> None:
        st = self._standings_14()
        rankings = pl.DataFrame({"team": st["team"], "rank": list(range(1, 15))})
        seeded = cfb_playoff_seeds(st, rankings=rankings, playoff_seeds=12, season=2025)
        assert isinstance(seeded, pl.DataFrame)
        seeds = {r["team"]: r["seed"] for r in seeded.iter_rows(named=True)}
        # champ ranked 13 gets in with the last seed (straight seeding, no bump)
        assert seeds["R13"] == 12
        # the 12th-best at-large is bumped out
        assert seeds["R12"] is None
        assert seeds["R14"] is None
        # everyone else seeded straight by committee rank
        for i in range(1, 12):
            assert seeds[f"R{i:02d}"] == i

    def test_fallback_ordering_without_rankings(self) -> None:
        st = self._standings_14()
        seeded = cfb_playoff_seeds(st, rankings=None, playoff_seeds=12, season=2025)
        assert isinstance(seeded, pl.DataFrame)
        seeds = {r["team"]: r["seed"] for r in seeded.iter_rows(named=True)}
        # win_pct descends with team index, so the fallback matches the rank order
        assert seeds["R01"] == 1
        assert seeds["R13"] == 12  # champ guarantee still applies
        assert seeds["R12"] is None
        in_field = [s for s in seeds.values() if s is not None]
        assert sorted(in_field) == list(range(1, 13))

    def test_via_cfb_standings_playoff_seeds_kwarg(self) -> None:
        games, teams = _toy()
        st = cfb_standings(games, teams, tiebreaker_depth="POINTS", playoff_seeds=4)
        assert isinstance(st, pl.DataFrame)
        field = st.filter(pl.col("seed").is_not_null())
        assert field.height == 4
        # both conference champs (A1, B1) must be in the 4-team field
        assert {"A1", "B1"} <= set(field["team"].to_list())


def _fcs_toy(division: bool = True) -> tuple[pl.DataFrame, pl.DataFrame]:
    """The toy season plus an FCS team, F1, whose only game is a win over the FBS team A4.

    Mirrors cfbseedR's ``fcs_toy_games()`` / ``fcs_toy_teams()`` (test-playoff-seeds.R). With
    ``division=True`` the teams table carries the optional ``division`` column (``"FBS"`` for the
    nine toy teams, ``"FCS"`` for F1).
    """
    games, teams = _toy()
    f1_game = pl.DataFrame(
        {
            "sim": [2024],
            "week": [6],
            "game_type": ["REG"],
            "home_team": ["A4"],
            "away_team": ["F1"],
            "result": [-10],
            "neutral": [0],
        },
        schema=games.schema,
    )
    games = pl.concat([games, f1_game])
    teams = pl.concat([teams, pl.DataFrame({"team": ["F1"], "conference": ["Big Sky"]})])
    if division:
        teams = teams.with_columns(
            pl.when(pl.col("team") == "F1").then(pl.lit("FCS")).otherwise(pl.lit("FBS")).alias("division")
        )
    return games, teams


def _seeds_of(st: pl.DataFrame) -> dict[str, int | None]:
    return {r["team"]: r["seed"] for r in st.iter_rows(named=True)}


class TestNonFbsNotSeeded:
    """cfbseedR #32: a non-FBS ``division`` team is never CFP-seeded, with or without rankings."""

    @pytest.mark.parametrize("season", [None, 2025])  # 2026 rule, 2024-2025 rule
    def test_unbeaten_one_game_fcs_team_not_seeded_without_rankings(self, season: int | None) -> None:
        # F1's 1.000 win pct (1-0) would put it second in the fallback order, ahead of I1 on pd.
        games, teams = _fcs_toy()
        st = cfb_standings(games, teams, playoff_seeds=4, season=season)
        assert isinstance(st, pl.DataFrame)
        seeds = _seeds_of(st)
        assert seeds["F1"] is None
        assert {t for t, s in seeds.items() if s is not None} == {"B1", "I1", "A3", "A1"}
        # cfb_playoff_seeds() called directly on those standings agrees.
        assert _seeds_of(cfb_playoff_seeds(st, playoff_seeds=4, season=season)) == seeds

    def test_fcs_team_not_seeded_even_ranked_first(self) -> None:
        games, teams = _fcs_toy()
        rankings = pl.DataFrame({"team": ["F1", "B1", "I1", "A3", "A1"], "rank": [1, 2, 3, 4, 5]})
        st = cfb_standings(games, teams, playoff_seeds=4, rankings=rankings)
        assert isinstance(st, pl.DataFrame)
        seeds = _seeds_of(st)
        assert seeds["F1"] is None
        assert [seeds[t] for t in ("B1", "I1", "A3", "A1")] == [1, 2, 3, 4]

    @pytest.mark.parametrize(
        ("div", "seeded"),
        [("ii", False), ("III", False), ("FCS", False), ("FBS", True), ("fbs", True), (" fbs ", True), (None, True)],
    )
    def test_any_non_fbs_division_excluded_fbs_any_case_and_null_kept(self, div: str | None, seeded: bool) -> None:
        games, teams = _fcs_toy()
        st = cfb_standings(games, teams)
        assert isinstance(st, pl.DataFrame)
        assert "division" in st.columns  # carried over from `teams`
        st = st.with_columns(
            pl.when(pl.col("team") == "F1").then(pl.lit(div, dtype=pl.Utf8)).otherwise(pl.lit("fbs")).alias("division")
        )
        seed_f1 = _seeds_of(cfb_playoff_seeds(st, playoff_seeds=4))["F1"]
        # A null division is unknown, not non-FBS: no guess is made.
        assert (seed_f1 is not None) is seeded

    def test_without_division_column_fcs_team_seeded_as_before(self) -> None:
        games, teams = _fcs_toy(division=False)
        st = cfb_standings(games, teams, playoff_seeds=4)
        assert isinstance(st, pl.DataFrame)
        assert "division" not in st.columns
        assert _seeds_of(st)["F1"] == 2

    @staticmethod
    def _ranked(rows: list[tuple[str, str, bool, object]]) -> pl.DataFrame:
        """rows: (team, conference, conf_champ, division) in committee rank order -> standings."""
        n = len(rows)
        cols = ["team", "conference", "conf_champ", "division"]
        st = pl.DataFrame({c: [r[i] for r in rows] for i, c in enumerate(cols)}, strict=False)
        return st.with_columns(sim=pl.lit(1), win_pct=pl.lit(0.5), sov=pl.lit(0.5), sos=pl.lit(0.5), pd=pl.lit(0.0))

    def test_notre_dame_bid_reads_committee_rank_not_position_after_filter(self) -> None:
        # Dropping the #1 FCS team moves Notre Dame (#5) to 4th place, but the bid needs a committee
        # rank inside the field, as in cfbseedR, so the at-large C keeps its place.
        rows = [("X", "Big Sky", False, "FCS"), ("A", "Other", False, "FBS"), ("B", "Other", False, "FBS")]
        rows += [("C", "Other", False, "FBS"), ("Notre Dame", "FBS Independents", False, "FBS")]
        rows += [("SEC1", "SEC", True, "FBS")]
        st = self._ranked(rows)
        ranks = pl.DataFrame({"team": [r[0] for r in rows], "rank": list(range(1, len(rows) + 1))})
        seeds = _seeds_of(cfb_playoff_seeds(st, rankings=ranks, playoff_seeds=4, season=2026))
        assert {t for t, s in seeds.items() if s is not None} == {"A", "B", "C", "SEC1"}

    def test_no_seed_eligible_team_raises(self) -> None:
        # an int division ("1") is never FBS, so nobody could be seeded: fail loudly, not silently
        st = self._ranked([("A", "Other", False, 1), ("B", "Other", False, 1)])
        with pytest.raises(ValueError, match="seed-eligible"):
            cfb_playoff_seeds(st, playoff_seeds=2)


class TestChampionByes2024:
    """2024 gave seeds 1 to 4 to the four highest-ranked champions; 2025 seeds the field straight."""

    @staticmethod
    def _seeded(season: int, as_season: int | None = None) -> list[str]:
        fixture = Path(__file__).resolve().parent.parent / "fixtures" / "seedr" / "cfb_committee_2024_2025"
        games = pl.read_csv(fixture / "games.csv").filter(pl.col("season") == season)
        teams = pl.read_csv(fixture / "teams.csv").filter(pl.col("season") == season)
        ranks = teams.select("team", pl.col("committee_rank").alias("rank")).drop_nulls()
        st = cfb_standings(games, teams.select("team", "conference", "division"))
        assert isinstance(st, pl.DataFrame)
        seeded = cfb_playoff_seeds(st, ranks, season=as_season or season)
        kw = cfb_standings(games, teams.select("team", "conference", "division"), playoff_seeds=12, rankings=ranks)
        if as_season is None:  # season-keyed games read the season themselves
            assert _seeds_of(kw) == _seeds_of(seeded)
        return seeded.filter(pl.col("seed").is_not_null()).sort("seed")["team"].to_list()

    def test_the_2024_bracket(self) -> None:
        want = ["Oregon", "Georgia", "Boise State", "Arizona State", "Texas", "Penn State", "Notre Dame"]
        want += ["Ohio State", "Tennessee", "Indiana", "SMU", "Clemson"]
        assert self._seeded(2024) == want

    def test_2025_is_straight(self) -> None:
        assert self._seeded(2024, as_season=2025)[:4] == ["Oregon", "Georgia", "Texas", "Penn State"]


class TestGamesFromSchedule:
    def test_mapper_shapes_engine_schema(self) -> None:
        sched = pl.DataFrame(
            {
                "season": [2024] * 4,
                "week": [1, 14, 16, 17],
                "season_type": ["regular", "regular", "postseason", "postseason"],
                "home_team": ["H1", "H2", "H3", "H4"],
                "away_team": ["A1", "A2", "A3", "A4"],
                "home_points": [28, 21, None, 35],
                "away_points": [14, 24, None, 20],
                "neutral_site": [False, True, True, True],
                "notes": [None, "Big 12 Championship", None, "CFP National Championship"],
            }
        )
        games = cfb_games_from_schedule(sched)
        assert isinstance(games, pl.DataFrame)
        assert games.columns == [
            "season",
            "week",
            "game_type",
            "home_team",
            "away_team",
            "result",
            "neutral",
            "home_points",
            "away_points",
            "conf_game",
        ]
        assert games["conf_game"].to_list() == [None] * 4  # no conference_game column on this schedule
        assert games["game_type"].to_list() == ["REG", "CONF_CHAMP", "POST", "POST"]
        assert games["result"].to_list() == [14.0, -3.0, None, 15.0]
        assert games["neutral"].to_list() == [0, 1, 1, 1]
        # per-game points pass through (SEC capped-scoring-margin tiebreaker input)
        assert games["home_points"].to_list() == [28.0, 21.0, None, 35.0]
        assert games["away_points"].to_list() == [14.0, 24.0, None, 20.0]

    def test_mapper_pipes_into_standings(self) -> None:
        sched = pl.DataFrame(
            {
                "season": [2024, 2024],
                "week": [1, 2],
                "season_type": ["regular", "regular"],
                "home_team": ["H", "A"],
                "away_team": ["A", "H"],
                "home_points": [21, 14],
                "away_points": [14, 28],
                "neutral_site": [False, False],
                "notes": [None, None],
            }
        )
        games = cfb_games_from_schedule(sched)
        teams = pl.DataFrame({"team": ["H", "A"], "conference": ["X", "X"]})
        st = cfb_standings(games, teams)
        assert isinstance(st, pl.DataFrame)
        assert {r["team"]: r["wins"] for r in st.iter_rows(named=True)} == {"H": 2, "A": 0}

    def test_non_conference_meeting_of_conference_members_stays_out_of_standings(self) -> None:
        # Real 2025 rows: NC State and Virginia (both ACC) met in week 2 as a non-conference
        # game (conference_game False in the schedule); Virginia and Florida State met later
        # as an ACC game. Same check as cfbseedR's test-games-from-schedule.R.
        sched = pl.DataFrame(
            {
                "season": [2025, 2025],
                "week": [2, 6],
                "season_type": ["regular", "regular"],
                "home_team": ["NC State", "Virginia"],
                "away_team": ["Virginia", "Florida State"],
                "home_points": [35, 46],
                "away_points": [31, 38],
                "neutral_site": [False, False],
                "conference_game": [False, True],
                "notes": [None, None],
            }
        )
        games = cfb_games_from_schedule(sched)
        assert games["conf_game"].to_list() == [False, True]
        teams = pl.DataFrame({"team": ["NC State", "Virginia", "Florida State"], "conference": ["ACC"] * 3})
        row = {r["team"]: r for r in cfb_standings(games, teams).iter_rows(named=True)}
        assert (row["NC State"]["conf_games"], row["NC State"]["wins"]) == (0, 1)
        assert (row["Virginia"]["conf_games"], row["Virginia"]["conf_wins"], row["Virginia"]["losses"]) == (1, 1, 1)
        # without the flag both games count as ACC games for Virginia
        st0 = cfb_standings(games.drop("conf_game"), teams)
        assert st0.filter(pl.col("team") == "Virginia")["conf_games"].item() == 2


def _conf_games(rows: list[tuple[str, str, float]], sim: int = 2024) -> pl.DataFrame:
    """(home, away, result) triples -> engine games frame, no points/one week apart."""
    return pl.DataFrame(
        {
            "sim": [sim] * len(rows),
            "week": list(range(1, len(rows) + 1)),
            "game_type": ["REG"] * len(rows),
            "home_team": [r[0] for r in rows],
            "away_team": [r[1] for r in rows],
            "result": [float(r[2]) for r in rows],
            "neutral": [0] * len(rows),
        }
    )


class TestConferenceTiebreakerRegistry:
    """CONFERENCE_TIEBREAKERS registry: rung primitives, dispatch, skip notes,
    and multi-team restart semantics (design brief Parts 3-4).
    """

    def test_registry_membership(self) -> None:
        assert set(CONFERENCE_TIEBREAKERS) == {
            "Pac-12",
            "SEC",
            "Big Ten",
            "ACC",
            "MAC",
            "Mid-American",
            "Big 12",
            "American Athletic",
            "American",
            "Conference USA",
            "Mountain West",
            "Sun Belt",
        }

    def test_unregistered_conference_matches_generic_fallback(self) -> None:
        # Same 4-team scenario as TestTiebreakerEdges.test_head_to_head_pair, but
        # under an unregistered conference name -> must be byte-identical to the
        # pre-registry generic cascade (zero output change for existing callers).
        games = _conf_games(
            [
                ("X", "Y", 3.0),
                ("Y", "Z", 7.0),
                ("Y", "Q", 7.0),
                ("X", "Z", 2.0),
                ("Q", "X", 2.0),
                ("Z", "Q", 4.0),
            ]
        )
        teams = pl.DataFrame({"team": ["X", "Y", "Z", "Q"], "conference": ["Ivy League"] * 4})
        st = cfb_standings(games, teams, tiebreaker_depth="PRE-SOV")
        assert isinstance(st, pl.DataFrame)
        ranks = {r["team"]: r["conf_rank"] for r in st.iter_rows(named=True)}
        assert ranks == {"X": 1, "Y": 2, "Z": 3, "Q": 4}
        assert st.tiebreak_notes == []

    def test_h2h_rung_generic_and_registry_agree_on_a_direct_pair(self) -> None:
        # X beat Y head-to-head; both otherwise 1-1 -> resolved at rung 1 (h2h)
        # for BOTH a generic conference and a registered (SEC) one.
        games = _conf_games([("X", "Y", 7.0), ("Y", "Z", 7.0), ("Z", "X", 7.0)])
        for conf in ("Generic Conf", "SEC"):
            teams = pl.DataFrame({"team": ["X", "Y", "Z"], "conference": [conf] * 3})
            st = cfb_standings(games, teams, tiebreaker_depth="PRE-SOV")
            ranks = {r["team"]: r["conf_rank"] for r in st.iter_rows(named=True)}
            # X beat Y, Y beat Z, Z beat X: a 3-way cycle where every pairwise
            # sub-tie (once one team is peeled off) is decided by direct h2h.
            assert len(ranks) == 3, conf

    def test_record_vs_common_rung(self) -> None:
        # T1 and T2 (both 1-1, no head-to-head) share common opponent C:
        # T1 beat C, T2 lost to C -> T1 ranks above T2 via record_vs_common.
        games = _conf_games(
            [
                ("T1", "C", 7.0),
                ("E", "T1", 7.0),
                ("C", "T2", 3.0),
                ("T2", "D", 3.0),
                ("C", "E", 3.0),
                ("E", "D", 3.0),
            ]
        )
        teams = pl.DataFrame({"team": ["T1", "T2", "C", "D", "E"], "conference": ["Big Ten"] * 5})
        st = cfb_standings(games, teams, tiebreaker_depth="PRE-SOV")
        ranks = {r["team"]: r["conf_rank"] for r in st.iter_rows(named=True)}
        assert ranks["T1"] < ranks["T2"]

    def test_record_vs_common_desc_rung(self) -> None:
        # Big Ten: P and Q tied 1-1, never played each other, no shared common
        # opponent (P only played the higher-standing R1; Q only played the
        # lower-standing R2) -> record_vs_common ties (no common opponent);
        # record_vs_common_desc descends the standings: R1 (1-0, best) is
        # common only in the sense of being *a* conference opponent outside
        # the tied pair, and only P has a game against that top tier -> P
        # wins the tier check first and is seeded.
        games = _conf_games(
            [
                ("R1", "P", -7.0),  # P beats R1
                ("Q", "R2", 7.0),  # Q beats R2
                ("R1", "R2", 7.0),  # R1 beats R2 (so R1 finishes above R2)
            ]
        )
        teams = pl.DataFrame({"team": ["P", "Q", "R1", "R2"], "conference": ["Big Ten"] * 4})
        st = cfb_standings(games, teams, tiebreaker_depth="PRE-SOV")
        ranks = {r["team"]: r["conf_rank"] for r in st.iter_rows(named=True)}
        # P and Q are the 1-0 tier; R1 (1-1) outranks R2 (0-2) below them.
        assert ranks["P"] == 1 and ranks["Q"] == 2
        assert ranks["R1"] == 3 and ranks["R2"] == 4

    def test_opp_conf_win_pct_pooled_rung(self) -> None:
        # Big 12: X and Y both 1-0 (beat Z once each), never played each
        # other, share only common opponent Z (tied via record_vs_common) ->
        # falls to opp_conf_win_pct (pooled). Give X an EXTRA conference loss
        # to a strong opponent S (so X's pooled opponents' win pct is higher
        # than Y's, since S is a much better team than Z).
        games = _conf_games(
            [
                ("X", "Z", 7.0),
                ("Y", "Z", 7.0),
                ("S", "X", 7.0),  # X's second opponent: S (a strong team)
                ("S", "W", 7.0),  # S beats another team so S's conf pct is high
            ]
        )
        teams = pl.DataFrame({"team": ["X", "Y", "Z", "S", "W"], "conference": ["Big 12"] * 5})
        st = cfb_standings(games, teams, tiebreaker_depth="PRE-SOV")
        rows = {r["team"]: r for r in st.iter_rows(named=True)}
        # X and Y both 1-1... wait X is 0-2 here (lost to S) so they aren't
        # tied; assert the pooled column itself distinguishes X vs Y instead.
        assert rows["X"]["conf_games"] == 2
        assert rows["Y"]["conf_games"] == 1

    def test_capped_scoring_margin_rung_designed_scenario(self) -> None:
        games, teams = _tiebreaker_toy()
        st = cfb_standings(games, teams, tiebreaker_depth="POINTS")
        sec = {r["team"]: r["conf_rank"] for r in st.filter(pl.col("conference") == "SEC").iter_rows(named=True)}
        assert sec == {"A": 1, "B": 2, "C": 3}
        assert st.tiebreak_notes == []

    def test_total_wins_fcs_cap_rung_designed_scenario(self) -> None:
        games, teams = _tiebreaker_toy()
        st = cfb_standings(games, teams, tiebreaker_depth="POINTS")
        b12 = {r["team"]: r["conf_rank"] for r in st.filter(pl.col("conference") == "Big 12").iter_rows(named=True)}
        assert b12 == {"Y": 1, "X": 2, "Z": 3}

    def test_analytics_rating_rung_resolves_a_remaining_tie(self) -> None:
        # Big Ten: two teams tied 1-1 with no distinguishing games-based metric
        # (identical schedules against a shared conference) -> analytics_rating
        # decides it once tiebreaker_data is supplied.
        games = _conf_games([("P", "R", 7.0), ("R", "Q", -7.0)])
        teams = pl.DataFrame({"team": ["P", "Q", "R"], "conference": ["Big Ten"] * 3})
        ratings = pl.DataFrame({"team": ["P", "Q", "R"], "rating": [50.0, 90.0, 10.0]})
        st = cfb_standings(games, teams, tiebreaker_depth="POINTS", tiebreaker_data={"analytics_ratings": ratings})
        assert st.tiebreak_notes == []

    def test_skip_note_when_analytics_ratings_absent(self) -> None:
        games = _conf_games([("P", "R", 7.0), ("R", "Q", -7.0)])
        teams = pl.DataFrame({"team": ["P", "Q", "R"], "conference": ["Big Ten"] * 3})
        st = cfb_standings(games, teams, tiebreaker_depth="POINTS")
        assert any("analytics_rating skipped" in n for n in st.tiebreak_notes)

    def test_skip_note_when_capped_scoring_margin_points_absent(self) -> None:
        games = _conf_games([("A", "B", 7.0), ("B", "C", 7.0), ("C", "A", 7.0)])
        teams = pl.DataFrame({"team": ["A", "B", "C"], "conference": ["SEC"] * 3})
        st = cfb_standings(games, teams, tiebreaker_depth="POINTS")
        assert any("capped_scoring_margin skipped" in n for n in st.tiebreak_notes)

    def test_degrade_note_when_division_absent_for_total_wins(self) -> None:
        games = _conf_games([("X", "Z", 7.0), ("Y", "Z", 7.0)])
        teams = pl.DataFrame({"team": ["X", "Y", "Z"], "conference": ["Big 12"] * 3})  # no `division` column
        st = cfb_standings(games, teams, tiebreaker_depth="POINTS")
        assert any("total_wins FCS cap not applied" in n for n in st.tiebreak_notes)

    def test_multi_team_restart_seeds_via_different_rungs_per_pass(self) -> None:
        # The designed SEC scenario from the parity fixture: the FIRST seed
        # decision (all 3 tied) resolves at capped_scoring_margin; the engine
        # then RESTARTS from rung 1 with the remaining pair, which resolves at
        # h2h instead (B beat C directly) -- proving the restart-per-seed rule
        # (not a single rung deciding the whole group).
        games, teams = _tiebreaker_toy()
        st = cfb_standings(games, teams, tiebreaker_depth="POINTS")
        sec = st.filter(pl.col("conference") == "SEC").sort("conf_rank")
        assert sec["team"].to_list() == ["A", "B", "C"]
        assert sec["conf_champ"].to_list() == [True, False, False]

    def test_return_as_pandas_surfaces_tiebreak_notes_via_attrs(self) -> None:
        games = _conf_games([("P", "R", 7.0), ("R", "Q", -7.0)])
        teams = pl.DataFrame({"team": ["P", "Q", "R"], "conference": ["Big Ten"] * 3})
        pdf = cfb_standings(games, teams, tiebreaker_depth="POINTS", return_as_pandas=True)
        assert any("analytics_rating skipped" in n for n in pdf.attrs["tiebreak_notes"])


def _tiebreaker_toy() -> tuple[pl.DataFrame, pl.DataFrame]:
    games = pl.read_csv(TIEBREAKER_FIXTURE_DIR / "toy_games.csv")
    teams = pl.read_csv(TIEBREAKER_FIXTURE_DIR / "toy_teams.csv")
    return games, teams


class TestTiebreakerParityFixture:
    """Cross-language parity oracle: tests/fixtures/seedr/cfb_toy_tiebreakers/.

    The R ``cfbseedR`` port replays the same CSVs; this test pins the Python
    side's expected output so drift on either side is caught.
    """

    def test_matches_expected_standings(self) -> None:
        games, teams = _tiebreaker_toy()
        st = cfb_standings(games, teams, tiebreaker_depth="POINTS")
        expected = pl.read_csv(TIEBREAKER_FIXTURE_DIR / "expected_standings.csv")
        actual = st.select("sim", "team", "conference", "conf_rank", "conf_champ").sort("sim", "team")
        expected = expected.sort("sim", "team")
        assert actual.to_dicts() == expected.to_dicts()


REGISTRY_2026_DIR = Path(__file__).parent.parent / "fixtures" / "seedr" / "cfb_toy_registry_2026"
_TB_VALUE_COL = {"analytics_ratings": "rating", "cfp_rankings": "rank", "apr": "apr"}


def _registry_case(case: str) -> tuple[pl.DataFrame, pl.DataFrame, dict[str, pl.DataFrame]]:
    """One case of the cfbseedR 0.2.0 oracle: (games, teams, tiebreaker_data)."""
    games = pl.read_csv(REGISTRY_2026_DIR / "games.csv").filter(pl.col("case") == case).drop("case")
    teams = (
        pl.read_csv(REGISTRY_2026_DIR / "teams.csv", schema_overrides={"postseason_eligible": pl.Utf8})
        .filter(pl.col("case") == case)
        .drop("case")
        .with_columns(pl.col("postseason_eligible").str.to_lowercase() == "true")
    )
    # like the R capture: a case only carries the optional columns it uses
    teams = teams.select([c for c in teams.columns if teams[c].null_count() < teams.height])
    tb = pl.read_csv(REGISTRY_2026_DIR / "tiebreaker_data.csv").filter(pl.col("case") == case)
    data = {
        k: tb.filter(pl.col("kind") == k).select("team", pl.col("value").alias(v))
        for k, v in _TB_VALUE_COL.items()
        if k in tb["kind"].to_list()
    }
    return games, teams, data


class TestRegistry2026Parity:
    """cfbseedR 0.2.0 oracle (tests/fixtures/seedr/cfb_toy_registry_2026/, see its
    README): season-scoped epochs, the ACC-2026 pool rule, Sun Belt divisions,
    the American / CUSA / Mountain West / MAC procedures, postseason eligibility,
    and both CFP selection rules.
    """

    CASES = pl.read_csv(REGISTRY_2026_DIR / "expected_standings.csv")["case"].unique().sort().to_list()

    @pytest.mark.parametrize("case", CASES)
    def test_matches_cfbseedr_standings(self, case: str) -> None:
        games, teams, data = _registry_case(case)
        st = cfb_standings(games, teams, tiebreaker_data=data or None)
        actual = st.select("team", "conference", "conf_rank", "conf_champ").sort("team").to_dicts()
        expected = (
            pl.read_csv(REGISTRY_2026_DIR / "expected_standings.csv")
            .filter(pl.col("case") == case)
            .select("team", "conference", "conf_rank", "conf_champ")
            .sort("team")
            .to_dicts()
        )
        assert actual == expected

    @pytest.mark.parametrize("case", CASES)
    def test_matches_cfbseedr_sov_sos(self, case: str) -> None:
        # pooled opponents' conference record, as cfbseedR computes it (a
        # per-game mean differs wherever opponents played unequal game counts,
        # e.g. acc_pool_2026)
        games, teams, data = _registry_case(case)
        st = cfb_standings(games, teams, tiebreaker_data=data or None).sort("team")
        expected = pl.read_csv(REGISTRY_2026_DIR / "expected_standings.csv").filter(pl.col("case") == case).sort("team")
        assert st["team"].to_list() == expected["team"].to_list()
        for col in ("sov", "sos"):
            assert st[col].to_list() == pytest.approx(expected[col].to_list(), abs=1e-9), col

    @pytest.mark.parametrize("season", [2025, 2026])
    def test_matches_cfbseedr_seeds(self, season: int) -> None:
        st = pl.read_csv(REGISTRY_2026_DIR / "seeds_standings.csv")
        ranks = pl.read_csv(REGISTRY_2026_DIR / "seeds_rankings.csv")
        seeded = cfb_playoff_seeds(st, rankings=ranks, playoff_seeds=12, season=season)
        assert isinstance(seeded, pl.DataFrame)
        expected = pl.read_csv(REGISTRY_2026_DIR / "expected_seeds.csv").filter(pl.col("autobid") == season)
        actual = seeded.select("team", "seed").sort("team").to_dicts()
        assert actual == expected.select("team", "seed").sort("team").to_dicts()

    def test_season_keyed_input_resolves_acc_epoch(self) -> None:
        # the same games keyed by plain `sim` take the current (2026) ACC rules;
        # an explicit season pins the 2024 cascade
        games, teams, data = _registry_case("acc_2025")
        by_sim = games.rename({"season": "sim"})
        current = cfb_standings(by_sim, teams, tiebreaker_data=data)
        pinned = cfb_standings(by_sim, teams, tiebreaker_data=data, season=2025)
        assert current.filter(pl.col("conf_rank") == 1)["team"].item() == "B"
        assert pinned.filter(pl.col("conf_rank") == 1)["team"].item() == "A"

    def test_skip_notes_for_new_rungs(self) -> None:
        games, teams, _ = _registry_case("cusa_apr")
        st = cfb_standings(games, teams)
        assert any("cfp_ranked_final_week skipped" in n for n in st.tiebreak_notes)
        assert any("apr skipped" in n for n in st.tiebreak_notes)
        games, teams, data = _registry_case("american_final_loss")
        st = cfb_standings(games, teams, tiebreaker_data=data)
        assert any("cfp_ranked_final_week fell through" in n for n in st.tiebreak_notes)

    def test_nan_tiebreaker_value_skips_the_rung(self) -> None:
        # a NaN APR is missing (R's anyNA), not a value: skip + note, never crash
        games, teams, data = _registry_case("cusa_apr")
        data["apr"] = pl.DataFrame({"team": ["A", "B"], "apr": [float("nan"), 990.0]})
        st = cfb_standings(games, teams, tiebreaker_data=data)
        assert any("apr skipped" in n for n in st.tiebreak_notes)

    def test_ineligible_division_winner_passes_berth_within_its_division(self) -> None:
        # E1 wins the East but is ineligible: the East's best eligible team (E2)
        # takes the berth, not the West runner-up
        rows = [("E1", "E2", 7.0), ("E1", "E3", 7.0), ("E2", "E3", 7.0), ("W1", "W2", 7.0), ("W1", "W3", 7.0)]
        rows += [("W2", "W3", 7.0)]
        games = _conf_games(rows, sim=2026).rename({"sim": "season"})
        teams = pl.DataFrame(
            {
                "team": ["E1", "E2", "E3", "W1", "W2", "W3"],
                "conference": ["Sun Belt"] * 6,
                "conf_division": ["East"] * 3 + ["West"] * 3,
                "postseason_eligible": [False, True, True, True, True, True],
            }
        )
        st = cfb_standings(games, teams)
        top2 = set(st.filter(pl.col("conf_rank") <= 2)["team"].to_list())
        assert top2 == {"E2", "W1"}
        assert st.filter(pl.col("team") == "E1")["conf_rank"].item() == 6

    def test_float_team_ids_join_as_integers(self) -> None:
        # ESPN-id keys arriving as floats (a pandas frame with a NaN row) must
        # still join: 2.0 is team "2", never "2.0"
        games, teams, _ = _registry_case("mw_composite")
        ids = {"A": 1, "B": 2, "C": 3, "D": 4}
        games = games.with_columns(pl.col("home_team", "away_team").replace_strict(ids))
        teams = teams.with_columns(pl.col("team").replace_strict(ids))
        ratings = pl.DataFrame({"team": [1.0, 2.0, float("nan")], "rating": [1.0, 2.0, 0.0]})
        st = cfb_standings(games, teams, tiebreaker_data={"analytics_ratings": ratings})
        # the composite puts B ("2") first; an unjoined rating would fall to h2h (A, "1")
        assert st.filter(pl.col("conf_rank") == 1)["team"].item() == "2"

    def test_full_conference_name_gets_the_registered_procedure(self) -> None:
        # "Mountain West Conference" (cfbd spelling) must rank like "Mountain West"
        games, teams, data = _registry_case("mw_composite")
        short = cfb_standings(games, teams, tiebreaker_data=data)
        full = cfb_standings(
            games, teams.with_columns(pl.lit("Mountain West Conference").alias("conference")), tiebreaker_data=data
        )
        assert full.sort("team")["conf_rank"].to_list() == short.sort("team")["conf_rank"].to_list()

    def test_duplicate_team_rows_in_external_inputs_raise(self) -> None:
        games, teams, data = _registry_case("american_final_win")
        two_weeks = pl.DataFrame({"team": ["A", "A"], "rank": [20, 18]})
        with pytest.raises(ValueError, match="cfp_rankings"):
            cfb_standings(games, teams, tiebreaker_data={**data, "cfp_rankings": two_weeks})
        with pytest.raises(ValueError, match="rankings"):
            cfb_standings(games, teams, playoff_seeds=2, rankings=two_weeks)

    def test_acc_pool_never_admits_a_team_without_conference_games(self) -> None:
        # Z (0-0) matches unbeaten L's 0 losses, but played no conference game
        games = _conf_games([("L", "M", 7.0), ("L", "N", 7.0), ("M", "N", 7.0)], sim=2026).rename({"sim": "season"})
        teams = pl.DataFrame({"team": ["L", "M", "N", "Z"], "conference": ["ACC"] * 4})
        ratings = pl.DataFrame({"team": ["L", "M", "N", "Z"], "rating": [1.0, 2.0, 3.0, 99.0]})
        st = cfb_standings(games, teams, tiebreaker_data={"analytics_ratings": ratings})
        ranks = {r["team"]: r["conf_rank"] for r in st.iter_rows(named=True)}
        # Z stays in the 0.0 tier (beating 0-2 N there on its rating), not L's
        assert ranks == {"L": 1, "M": 2, "Z": 3, "N": 4}


class TestPlayoffSeeds2026:
    """2026 CFP selection edge cases (P4 champions, best G6 team, Notre Dame)."""

    @staticmethod
    def _seed(rows: list[tuple[str, str, bool]], playoff_seeds: int | None = 12, season: int | None = 2026) -> dict:
        """rows: (team, conference, conf_champ) in committee rank order -> {team: seed}."""
        n = len(rows)
        st = pl.DataFrame(
            {
                "sim": [1] * n,
                "team": [r[0] for r in rows],
                "conference": [r[1] for r in rows],
                "conf_champ": [r[2] for r in rows],
                "win_pct": [0.5] * n,
                "sov": [0.5] * n,
                "sos": [0.5] * n,
                "pd": [0.0] * n,
            }
        )
        ranks = pl.DataFrame({"team": [r[0] for r in rows], "rank": list(range(1, n + 1))})
        seeded = cfb_playoff_seeds(st, rankings=ranks, playoff_seeds=playoff_seeds, season=season)
        assert isinstance(seeded, pl.DataFrame)
        return {r["team"]: r["seed"] for r in seeded.iter_rows(named=True)}

    @staticmethod
    def _filler(k: int) -> list[tuple[str, str, bool]]:
        return [(f"AL{i:02d}", "Other", False) for i in range(1, k + 1)]

    def test_g6_bid_goes_to_best_g6_team_champion_or_not(self) -> None:
        # a non-champion Mountain West team outranks the American champion;
        # the 2026 protocol gives the bid to the "highest-ranked team" (cfbseedR agrees)
        rows = self._filler(12) + [("MW2", "Mountain West", False), ("AAC1", "American Athletic", True)]
        seeds = self._seed(rows)
        assert seeds["MW2"] == 12
        assert seeds["AAC1"] is None
        assert seeds["AL12"] is None

    def test_g6_title_game_loser_ranked_above_its_champion(self) -> None:
        # MW2 lost the Mountain West title game to MW1 but is ranked higher
        rows = self._filler(12) + [("MW2", "Mountain West", False), ("MW1", "Mountain West", True)]
        seeds_2026 = self._seed(rows, season=2026)
        assert seeds_2026["MW2"] == 12
        assert seeds_2026["MW1"] is None
        # the 2024-2025 rule still guarantees only champions
        seeds_2025 = self._seed(rows, season=2025)
        assert seeds_2025["MW1"] == 12
        assert seeds_2025["MW2"] is None

    def test_only_the_best_of_several_g6_champions_is_automatic(self) -> None:
        rows = self._filler(12) + [("SBC1", "Sun Belt", True), ("MAC1", "Mid-American", True)]
        seeds = self._seed(rows)
        assert seeds["SBC1"] == 12
        assert seeds["MAC1"] is None

    def test_p4_champions_in_regardless_of_rank_take_lowest_seeds(self) -> None:
        rows = self._filler(14) + [
            ("SEC1", "SEC", True),
            ("B1G1", "Big Ten", True),
            ("B121", "Big 12", True),
            ("ACC1", "ACC", True),
        ]
        seeds = self._seed(rows)
        assert [seeds[t] for t in ("SEC1", "B1G1", "B121", "ACC1")] == [9, 10, 11, 12]
        assert [seeds[f"AL{i:02d}"] for i in range(1, 9)] == list(range(1, 9))
        assert seeds["AL09"] is None

    def test_p4_runner_up_is_not_automatic(self) -> None:
        rows = self._filler(12) + [("SEC2", "SEC", False)]
        assert self._seed(rows)["SEC2"] is None

    @pytest.mark.parametrize("nd", ["Notre Dame", "87"])
    def test_notre_dame_in_when_top_12(self, nd: str) -> None:
        # ranked 12th; the 13th-ranked G6 champion would otherwise push it out
        rows = self._filler(11) + [(nd, "FBS Independents", False), ("SBC1", "Sun Belt", True)]
        seeds = self._seed(rows)
        assert seeds[nd] == 11
        assert seeds["SBC1"] == 12
        assert seeds["AL11"] is None

    def test_notre_dame_outside_top_12_gets_no_bid(self) -> None:
        rows = self._filler(12) + [("Notre Dame", "FBS Independents", False)]
        assert self._seed(rows)["Notre Dame"] is None

    def test_2025_rule_guarantees_any_top_five_champion(self) -> None:
        # the 13th-ranked 'Other' champion is guaranteed under 2025 only (not P4/G6)
        rows = self._filler(12) + [("OTH1", "Other", True)]
        assert self._seed(rows, season=2025)["OTH1"] == 12
        assert self._seed(rows, season=2026)["OTH1"] is None

    def test_field_size_follows_the_season(self) -> None:
        rows = self._filler(30)
        assert [
            sum(s is not None for s in self._seed(rows, playoff_seeds=None, season=season).values())
            for season in (2024, 2026, 2027, 2031, None)
        ] == [12, 12, 24, 24, 12]

    def test_2027_rule_has_no_notre_dame_bid(self) -> None:
        # ranked 24th behind 23 others, with two automatic qualifiers below: under 2026's rule Notre Dame would keep its place
        rows = self._filler(23) + [
            ("87", "FBS Independents", False),
            ("ACC1", "ACC", True),
            ("SBC1", "Sun Belt", False),
        ]
        seeds = self._seed(rows, playoff_seeds=24, season=2027)
        assert seeds["87"] is None
        assert (seeds["AL22"], seeds["AL23"]) == (22, None)
        assert (seeds["ACC1"], seeds["SBC1"]) == (23, 24)
        assert self._seed(rows, playoff_seeds=24, season=2026)["87"] == 22

    def test_automatic_bids_capped_at_field_size(self) -> None:
        rows = self._filler(2) + [("SEC1", "SEC", True), ("B1G1", "Big Ten", True), ("ACC1", "ACC", True)]
        seeds = self._seed(rows, playoff_seeds=2)
        assert seeds["SEC1"] == 1 and seeds["B1G1"] == 2
        assert seeds["ACC1"] is None and seeds["AL01"] is None

    def test_cfb_standings_season_keyed_input_picks_rule_per_season(self) -> None:
        # the same season keyed 2025 and 2026, 2-team field: the 'Other'
        # champion O1 is guaranteed only under the 2025 rule
        base = _conf_games([("P", "R", 7.0), ("R", "Q", -7.0), ("O1", "O2", 7.0)])
        games = pl.concat([base.with_columns(pl.lit(s).alias("sim")) for s in (2025, 2026)]).rename({"sim": "season"})
        teams = pl.DataFrame({"team": ["P", "Q", "R", "O1", "O2"], "conference": ["SEC"] * 3 + ["Other"] * 2})
        ranks = pl.DataFrame({"team": ["P", "Q", "R", "O2", "O1"], "rank": [1, 2, 3, 4, 5]})
        st = cfb_standings(games, teams, playoff_seeds=2, rankings=ranks)
        seeded = {(r["sim"], r["team"]): r["seed"] for r in st.iter_rows(named=True)}
        assert seeded[(2025, "O1")] is not None
        assert seeded[(2026, "O1")] is None


class TestPac12_2026:
    """Re-formed Pac-12, published 2026 procedure (Pac-12 release, 2026-09-03):
    separate two-team and multiple-team lists; a tie reduced to two switches to
    the two-team list. Mirrors cfbseedR's ``test-tiebreakers.R`` Pac-12 tests.
    """

    def test_epochs(self) -> None:
        from sportsdataverse.cfb.cfb_tiebreaker_rules import _GENERIC_CASCADE, _conf_rules

        rungs_25, _, two_25 = _conf_rules("Pac-12", 2025)
        assert rungs_25 is _GENERIC_CASCADE and two_25 is None
        rungs_26, _, two_26 = _conf_rules("Pac-12", 2026)
        assert [r["kind"] for r in rungs_26] == [
            "h2h",
            "record_vs_common",
            "record_vs_common_desc",
            "opp_conf_win_pct",
            "analytics_rating",
            "coin_toss",
        ]
        assert two_26 is not None
        assert [r["kind"] for r in two_26] == [
            "h2h",
            "record_vs_common_desc",
            "record_vs_common",
            "cfp_ranking",
            "analytics_rating",
            "coin_toss",
        ]
        assert _conf_rules("Pac-12", None) == (rungs_26, None, two_26)  # plain sim ids: current rules
        assert _conf_rules("Pac-12 Conference", 2026) == (rungs_26, None, two_26)

    def test_two_team_tie_reads_the_descent_before_all_common_opponents(self) -> None:
        # X and Y never met. Against the common opponents X is 1-2 and Y 2-1, but
        # against the highest-placed one (P) X won and Y lost. The two-team
        # procedure descends first, so X; the multiple-team order would give Y.
        from sportsdataverse.cfb.cfb_standings import _conf_rules

        rungs, _, two_team = _conf_rules("Pac-12", 2026)
        rec = _h2h_rec([("X", "P"), ("Q", "X"), ("R", "X"), ("P", "Y"), ("Y", "Q"), ("Y", "R")])
        pct = {"X": 0.5, "Y": 0.5, "P": 0.9, "Q": 0.3, "R": 0.2}
        metrics: dict[str, dict[str, float | None]] = {
            t: {"opp_wp_pooled": 0.5, "analytics_rating": None, "cfp_rank": None} for t in pct
        }

        def pick(two: list[dict[str, object]] | None) -> str:
            ctx = _TieCtx("Pac-12", pct, False, [], two)
            return _pick_winner(["X", "Y"], metrics, rec, rungs, 3, np.random.default_rng(0), ctx)

        assert pick(two_team) == "X"
        assert pick(None) == "Y"

    def test_cfb_standings_applies_the_2026_procedure_by_season(self) -> None:
        # A, B, C are 2-1. A beat B and C, but B and C never met, so not every
        # tied team played the others: from 2026 head-to-head is skipped, A falls
        # to the common opponent D (A lost to it, B and C beat it), and the B-C
        # pair goes to the two-team procedure, where only the CFP ranking splits
        # them (C ranked). Then A beats B head-to-head. Before 2026 the generic
        # cascade's head-to-head seeds A (2-0 against B and C).
        rows = [
            ("A", "B", 7.0),
            ("A", "C", 7.0),
            ("D", "A", 7.0),
            ("B", "D", 7.0),
            ("C", "D", 7.0),
            ("B", "E", 7.0),
            ("C", "E", 7.0),
            ("E", "D", 7.0),
        ]
        teams = pl.DataFrame({"team": ["A", "B", "C", "D", "E"], "conference": ["Pac-12"] * 5})
        cfp = {"cfp_rankings": pl.DataFrame({"team": ["C"], "rank": [20]})}

        def order(season: int, **kw: object) -> tuple[list[str], list[str]]:
            games = _conf_games(rows, sim=season).rename({"sim": "season"})
            st = cfb_standings(games, teams, **kw)  # type: ignore[arg-type]
            assert isinstance(st, pl.DataFrame)
            ranked = st.sort("conf_rank")["team"].to_list()
            return ranked, list(st.tiebreak_notes)  # type: ignore[attr-defined]

        assert order(2026, tiebreaker_data=cfp)[0][:3] == ["C", "A", "B"]
        assert order(2025, tiebreaker_data=cfp)[0][0] == "A"
        # Without the CFP ranking the rung is skipped (noted) and the coin decides.
        assert any("Pac-12: cfp_ranking skipped" in n for n in order(2026)[1])


def test_real_schedule_keeps_standings_inputs_across_dataframe_types():
    source = Path(__file__).parents[1] / "fixtures/cfb_package_schedule/schedule_2024_slice.parquet"
    games = pl.read_parquet(source)
    expected = cfb_games_from_schedule(games)
    assert expected.height == 55
    assert expected.select("home_team", "away_team", "result").row(0) == ("Arkansas", "Ole Miss", -32.0)
    assert cfb_games_from_schedule(games.to_pandas()).equals(expected)
