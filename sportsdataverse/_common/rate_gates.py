"""Rank sample gates for the basketball season tables: each rate's split-half r = 0.5 point.

A ``<m>_rank`` / ``<m>_pct`` is published only when the rate's own sample ``<m>_n`` reaches the
gate here. ``<m>_n`` is the rate's real denominator (BB-D2 grammar): field-goal attempts for
eFG% and FT rate, rebound chances for ORB%, possessions for the ratings and turnover rate, the
clock in regulation games for pace, the thinner side's possessions for an on/off difference. A
gate is ``M``, the sample at which the rate is half signal: on odd / even regular-season games its
split-half reliability follows ``r(n) = n / (n + M)``, so ``r(M) = 0.5``. Each ``M`` is rounded UP
to two significant figures, so a ranked row is at least half signal on the seasons it was fitted
on; on later holdout seasons the median rate is about half signal at its gate. ``math.inf`` marks
a rate whose curve never comes near 0.5 (its ``M`` would sit past twice the largest sample seen):
it is never ranked.

Fitted by ``tools/fit_rate_gates.py`` on each league's train seasons (its ``SPANS``; the later
holdout seasons are scored in ``tests/tools/test_fit_rate_gates.py``), from the ESPN team box
scores (team rates) and the BB-D6 game impact box (on/off). The study behind the unit choice
(real denominator against possessions everywhere, and the published conventions) is summarized
in sportsdataverse-py #1126.

* :data:`TEAM_MIN_N` gates the team rates (``{lg}_team_season_rates``, and the BB-D3 rates
  ``{lg}_team_strength`` carries) and the lineup rates (``{lg}_lineup_seasons``). A full team season
  clears the gates of the twelve BB-D3 rates; a split may not (a clutch split never does), and the
  three-point percentages (``fg3_pct``, ``opp_fg3_pct``) mostly never do (only ``fg3_pct`` in the
  NBA and in women's college has a finite gate). A lineup's rate spreads at least as widely as a team's (on the NBA 2017-2026 possessions the five-man ``M`` is 0.3 to 0.9
  times the team one), so the team gate is a conservative lineup gate.
* :data:`PLAYER_BOX_MIN_N` gates the per-game box columns of ``{lg}_player_war`` (``pts_pg`` /
  ``reb_pg`` / ``ast_pg``, ``_n`` = games), fitted on the ESPN player box scores. A player's scoring,
  rebounding and passing role shows in one or two games (``M`` 0.6-1.3 games), so the gate is one
  game in the pros and one or two in college: nearly every player who played is ranked.
* :data:`PLAYER_RANK_MIN_N` gates the other rates of ``{lg}_player_season_ranks``, on the same player
  games: a per-game line in games (one to five), a per-36 rate and usage in minutes (23 to 260), a
  shooting percentage in attempts (24 free throws, 55 to 82 shots; 120 to 210 for effective and
  true shooting). ``fg3_pct`` has no finite gate in any league: a season holds too few threes.
* :data:`ON_OFF_MIN_N` gates ``{lg}_player_on_off``. The on-court ratings clear it for most
  rotation players; an on/off difference rarely does, and in college no difference is ever ranked
  (its curve never comes near half signal), so most difference ranks are null.
* :data:`IMPACT_MIN_N` holds the same r = 0.5 point for the ``{lg}_player_impact`` ratings, fitted by
  ``tools/evaluate_impact_gates.py`` on the regular seasons through 2023. It lists only the ratings that were
  also half signal at their gate in 2025 and 2026: the SPM and BPM families, and NBA offensive and
  total adjusted RAPM. Plain RAPM and defensive adjusted RAPM are absent: a season holds too few
  possessions to see them reach half signal.

**Internal** -- not re-exported at the top-level ``sportsdataverse`` package.
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Mapping

__all__ = [
    "IMPACT_MIN_N",
    "LEVELS",
    "NBA_LEVEL",
    "NCAA_LEVEL",
    "ON_OFF_MIN_N",
    "PLAYER_BOX_MIN_N",
    "PLAYER_RANK_MIN_N",
    "TEAM_MIN_N",
    "on_off_gates",
    "player_box_gates",
    "team_gates",
]

#: The population labels a gate table is keyed by.
LEVELS: tuple[str, ...] = ("nba", "wnba", "mbb", "wbb")
#: The adapters' league arguments -> their level.
NBA_LEVEL: dict[str, str] = {"00": "nba", "10": "wnba"}
NCAA_LEVEL: dict[str, str] = {"mens": "mbb", "womens": "wbb"}

# Fitted by tools/fit_rate_gates.py (train seasons of its SPANS; tests/fixtures/bb_rate_gates holds
# the curves); refit and paste, never hand-tune. ``math.inf``: never ranked (see the module docstring).
#
# The on/off gates were refitted on 2026-11-17 with the NBA / WNBA off side over the player's span with
# the team, one span per season type, as player_on_off(tenure=True) counts it (sportsdataverse-py #1218):
# NBA off_rtg_diff 2400 -> 2500, def_rtg_diff 3400 -> 3900 and net_rtg_diff 7900 -> 7100, WNBA
# off_rtg_diff 720 -> 750. NBA net_rtg_on 3200 -> 3100 is release drift since the 2026-11-06 fit: the on
# side does not use the span, and its curve is the same with and without it.
#
# Refitted again on 2026-11-18 (tools/fit_rate_gates.py --kind on_off, SPAN_VERSION 3) on the listed-games
# span of sportsdataverse-py #1240: it opens at the player's first listed game (a box-score DNP or the
# inactive list) and, where every game names everyone who played, closes at his last. Only the _diff
# curves move (the on side does not use the span; its curves are unchanged): NBA def_rtg_diff
# 3900 -> 4000 (train M 3813 -> 3914) and net_rtg_diff 7100 -> 7300 (M 7029 -> 7252), WNBA off_rtg_diff
# 750 -> 780 (M 749 -> 776). NBA off_rtg_diff stays 2500 (M 2425 -> 2420); WNBA net_rtg_diff stays never
# ranked (train M 2333 -> 2437, holdout curve still never near half signal).
#
# The college team gates were refitted on 2026-11-26 (--kind team) with the box possession estimate at the
# college free-throw weight 0.475 (sportsdataverse._common.possessions), closer to the counted possessions
# the tables' ``_n`` uses than 0.44: MBB off_rtg 270 -> 280 (train M 273), def_rtg 460 -> 450 (M 444),
# tov_pct 450 -> 460 (M 453); every WBB gate and every other MBB gate is unchanged. Holdout median / worst
# reliability: MBB 0.4919 / 0.4301 before and after, WBB median 0.5029 -> 0.5026, worst 0.4116.
#
# Owner ruling (2026-11-17): WNBA on/off net_rtg_diff is never ranked (math.inf), NOT a fitted value.
# Its train fit (2018-2022) gives M 2333, a gate of 2400, but on the unseen 2023-2025 seasons the span
# curve never comes near half signal: r -0.04 to 0.37 over 10 bins, and the fitted M lands past twice
# the largest sample, so the gate would score r = 0 there (the whole-season fit had 0.48 at 2600).
#
# Owner-accepted exceptions (owner decision, 2026-11-09): two WNBA gates stay ranked although on the
# unseen 2023-2025 seasons they are under a third signal (holdout r = gate / (gate + holdout M)): team
# ``pace`` 7 games (0.331) and on/off ``off_rtg_on`` 610 (0.263; 0.267 on the 2026-11-06 fixture, the
# 0.263 #1142 re-measured on the current releases: release drift, not the span). On/off ``off_rtg_diff``
# was a third (720, 0.314); the span refit lifts it to 0.351 at 750, the listed-games refit to 0.370
# at 780. For pace and off_rtg_on,
# re-measured season by season on the current releases (possessions PIPELINE_VERSION 7), no data or
# source defect drives them: the gates refit to the same values, on-court possessions tie out to the
# team's, no span season predates 2015 (the two-halves era), and the team off_rtg of both sources
# (ESPN box, stats.nba.com possessions) drops on 2023-2025 as off_rtg_on does. Pace's dip is 2025
# alone (13 teams). The figures are the fit's inputs, not the published tables': pace is ESPN box
# possessions per game (the table's possession-table pace per 40 minutes scores 0.44 at 7), and
# the on/off halves include playoff games (regular season alone, 2026-11-09 whole-season
# fit: off_rtg_on 0.35, off_rtg_diff never half signal). tests/tools/test_fit_rate_gates.py pins exactly these (ACCEPTED_LOW_HOLDOUT);
# evidence in sportsdataverse-py #1142 and docs/architecture/model-lineage.md.
#: Level -> team / lineup rate -> the smallest ``<m>_n`` it is ranked on (``net_rtg``: poss +
#: opp_poss; ``pace``: the clock in regulation games; ``orb_pct``: rebound chances; ``efg_pct`` /
#: ``ft_rate``: FGA; ``fg3_pct``: 3PA).
TEAM_MIN_N: dict[str, dict[str, float]] = {
    "nba": {
        "off_rtg": 1300, "def_rtg": 2000, "net_rtg": 2000, "pace": 5, "efg_pct": 1200, "tov_pct": 1400,
        "orb_pct": 410, "ft_rate": 1300, "opp_efg_pct": 1900, "opp_tov_pct": 960, "opp_orb_pct": 1200,
        "opp_ft_rate": 1500, "fg3_pct": 1800, "opp_fg3_pct": math.inf,
    },
    "wnba": {
        "off_rtg": 660, "def_rtg": 810, "net_rtg": 840, "pace": 7, "efg_pct": 750, "tov_pct": 1100,
        "orb_pct": 220, "ft_rate": 720, "opp_efg_pct": 1300, "opp_tov_pct": 350, "opp_orb_pct": 860,
        "opp_ft_rate": 880, "fg3_pct": math.inf, "opp_fg3_pct": math.inf,
    },
    "mbb": {
        "off_rtg": 280, "def_rtg": 450, "net_rtg": 430, "pace": 4, "efg_pct": 500, "tov_pct": 460,
        "orb_pct": 160, "ft_rate": 530, "opp_efg_pct": 630, "opp_tov_pct": 340, "opp_orb_pct": 330,
        "opp_ft_rate": 450, "fg3_pct": math.inf, "opp_fg3_pct": math.inf,
    },
    "wbb": {
        "off_rtg": 130, "def_rtg": 470, "net_rtg": 360, "pace": 3, "efg_pct": 230, "tov_pct": 210,
        "orb_pct": 160, "ft_rate": 550, "opp_efg_pct": 600, "opp_tov_pct": 300, "opp_orb_pct": 240,
        "opp_ft_rate": 420, "fg3_pct": 350, "opp_fg3_pct": math.inf,
    },
}  # fmt: skip
#: Level -> on/off rating -> the smallest ``<m>_n`` it is ranked on (``_on``: the on-court possessions
#: of that side, both for net; ``_diff``: the thinner of on and off).
ON_OFF_MIN_N: dict[str, dict[str, float]] = {
    "nba": {"off_rtg_on": 1700, "def_rtg_on": 1600, "net_rtg_on": 3100,
            "off_rtg_diff": 2500, "def_rtg_diff": 4000, "net_rtg_diff": 7300},
    "wnba": {"off_rtg_on": 610, "def_rtg_on": 1200, "net_rtg_on": 1600,
             "off_rtg_diff": 780, "def_rtg_diff": math.inf, "net_rtg_diff": math.inf},
    "mbb": {"off_rtg_on": 530, "def_rtg_on": 750, "net_rtg_on": 1100,
            "off_rtg_diff": math.inf, "def_rtg_diff": math.inf, "net_rtg_diff": math.inf},
    "wbb": {"off_rtg_on": 240, "def_rtg_on": 590, "net_rtg_on": 600,
            "off_rtg_diff": math.inf, "def_rtg_diff": math.inf, "net_rtg_diff": math.inf},
}  # fmt: skip

#: Level -> ``{lg}_player_impact`` rating -> the possessions (``<m>_n``: that side's, or both for a net rating) at
#: which it is half signal.
#: Fit: ``tools/evaluate_impact_gates.py``, which refits every rating on each half of a season's alternating
#: regular-season games. Train: the current-era seasons through 2023 (NBA from 2016, WNBA from 2006; adjusted RAPM a
#: season later). 2024 only supplies the priors of 2025. Held out: 2025 and 2026, scored once at the fixed gate.
#: Rule (``tools/impact_minimums.md``): the train curve must cross r = 0.5 within the samples seen, the gate is that
#: M rounded up to two significant figures, and it is kept only if the held-out r at the gate is at least 0.5.
#: Held-out r: NBA ospm 0.594, dspm 0.708, spm 0.583, obpm 0.510, dbpm 0.556, bpm 0.545, o_adj_rapm 0.566,
#: adj_rapm 0.581; WNBA ospm 0.577, dspm 0.656, spm 0.526, dbpm 0.604, bpm 0.527. An earlier look had used the
#: same two seasons, so this is a check, not an untouched test; 2027 is the next one.
#: Left out, WNBA: obpm (490, held-out 0.433), o_adj_rapm (620, 0.376) and adj_rapm (1,400, 0.460) fall short.
#: Left out, both leagues: o_rapm, d_rapm, rapm and d_adj_rapm, whose M lies past the largest sample seen.
#: Evidence: ``tests/fixtures/bb_refit_reliability/impact_gate_review.csv``.
IMPACT_MIN_N: dict[str, dict[str, float]] = {
    "nba": {"ospm": 480, "dspm": 500, "spm": 1100, "obpm": 740, "dbpm": 370, "bpm": 1400,
            "o_adj_rapm": 1600, "adj_rapm": 3400},
    "wnba": {"ospm": 490, "dspm": 700, "spm": 1000, "dbpm": 430, "bpm": 1100},
}  # fmt: skip

#: Level -> per-game box rate -> the fewest games (``<m>_n``) it is ranked on.
PLAYER_BOX_MIN_N: dict[str, dict[str, float]] = {
    "nba": {"pts_pg": 1, "reb_pg": 1, "ast_pg": 1},
    "wnba": {"pts_pg": 1, "reb_pg": 1, "ast_pg": 1},
    "mbb": {"pts_pg": 1, "reb_pg": 2, "ast_pg": 2},
    "wbb": {"pts_pg": 1, "reb_pg": 2, "ast_pg": 2},
}

#: Level -> season rate of ``{lg}_player_season_ranks`` -> the smallest ``<m>_n`` it is ranked on: games for a
#: ``_pg`` rate, minutes for a ``_per36`` rate and usage, attempts for a shooting rate. The points, rebounds and
#: assists rates have theirs in :data:`PLAYER_BOX_MIN_N` and ``player_box_expected.PER36_MIN_N``.
PLAYER_RANK_MIN_N: dict[str, dict[str, float]] = {
    "nba": {"min_pg": 1, "stl_pg": 5, "blk_pg": 3, "tov_pg": 2, "fg3m_pg": 2,
           "stl_per36": 260, "blk_per36": 65, "tov_per36": 130, "fg3m_per36": 61,
           "fg_pct": 63, "fg3_pct": math.inf, "ft_pct": 24, "efg_pct": 200, "ts_pct": 210, "usg_pct": 23},
    "wnba": {"min_pg": 1, "stl_pg": 4, "blk_pg": 3, "tov_pg": 3, "fg3m_pg": 2,
            "stl_per36": 260, "blk_per36": 73, "tov_per36": 240, "fg3m_per36": 54,
            "fg_pct": 82, "fg3_pct": math.inf, "ft_pct": 29, "efg_pct": 190, "ts_pct": 200, "usg_pct": 31},
    "mbb": {"min_pg": 1, "stl_pg": 4, "blk_pg": 3, "tov_pg": 3, "fg3m_pg": 2,
           "stl_per36": 220, "blk_per36": 58, "tov_per36": 170, "fg3m_per36": 62,
           "fg_pct": 55, "fg3_pct": math.inf, "ft_pct": 25, "efg_pct": 170, "ts_pct": 190, "usg_pct": 40},
    "wbb": {"min_pg": 1, "stl_pg": 4, "blk_pg": 3, "tov_pg": 3, "fg3m_pg": 2,
           "stl_per36": 170, "blk_per36": 58, "tov_per36": 150, "fg3m_per36": 59,
           "fg_pct": 62, "fg3_pct": math.inf, "ft_pct": 27, "efg_pct": 120, "ts_pct": 120, "usg_pct": 35},
}  # fmt: skip


def _gates(table: Mapping[str, Mapping[str, float]], level: str | None, metrics: Iterable[str]) -> dict[str, float]:
    if level is None:
        return {}
    if level not in table:
        raise KeyError(f"no sample gates for level {level!r}; expected one of {sorted(table)}")
    return {m: table[level][m] for m in metrics if m in table[level]}


def team_gates(level: str | None, metrics: Iterable[str]) -> dict[str, float]:
    """The :data:`TEAM_MIN_N` gates of ``level`` for the ``metrics`` that have one (``None``: no gates).

    Args:
        level: ``"nba"``, ``"wnba"``, ``"mbb"``, ``"wbb"``, or ``None`` for no sample gate.
        metrics: The ranked metrics of the table.

    Returns:
        Metric -> the smallest ``<m>_n`` it is ranked on, for the metrics with a gate.

    Raises:
        KeyError: If ``level`` is not one of :data:`LEVELS`.

    Example:
        Quick start::

            from sportsdataverse._common.rate_gates import team_gates
            team_gates("nba", ["off_rtg", "efg_pct"])
    """
    return _gates(TEAM_MIN_N, level, metrics)


def on_off_gates(level: str | None, metrics: Iterable[str]) -> dict[str, float]:
    """The :data:`ON_OFF_MIN_N` gates of ``level`` for the ``metrics`` that have one (``None``: no gates).

    Args:
        level: ``"nba"``, ``"wnba"``, ``"mbb"``, ``"wbb"``, or ``None`` for no sample gate.
        metrics: The ranked on/off ratings.

    Returns:
        Metric -> the smallest ``<m>_n`` it is ranked on, for the metrics with a gate.

    Raises:
        KeyError: If ``level`` is not one of :data:`LEVELS`.

    Example:
        Quick start::

            from sportsdataverse._common.rate_gates import on_off_gates
            on_off_gates("wbb", ["net_rtg_on", "net_rtg_diff"])
    """
    return _gates(ON_OFF_MIN_N, level, metrics)


def player_box_gates(level: str | None, metrics: Iterable[str]) -> dict[str, float]:
    """The :data:`PLAYER_BOX_MIN_N` gates of ``level`` for the ``metrics`` that have one (``None``: no gates).

    Args:
        level: ``"nba"``, ``"wnba"``, ``"mbb"``, ``"wbb"``, or ``None`` for no sample gate.
        metrics: The ranked per-game box rates.

    Returns:
        Metric -> the fewest games it is ranked on, for the metrics with a gate.

    Raises:
        KeyError: If ``level`` is not one of :data:`LEVELS`.

    Example:
        Quick start::

            from sportsdataverse._common.rate_gates import player_box_gates
            player_box_gates("mbb", ["pts_pg", "reb_pg"])
    """
    return _gates(PLAYER_BOX_MIN_N, level, metrics)
