"""Shot-location inputs and assist credit for the Hoop Explorer offensive rating.

Keep the rim, midrange and three-point indexes aligned with RatingUtils.ts.
mbb_ratings applies the rebound adjustment to possession and point production.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import NamedTuple

from sportsdataverse.mbb.mbb_lineup_stats import LineupStatSet, _field_val

#: Shot-location keys in upstream iteration order (``RatingUtils.ts:432``).
_SHOT_LOCS: tuple[str, str, str] = ("2prim", "2pmid", "3p")

#: ``shotLocToLoc`` (``RatingUtils.ts:433-437``) -- maps a shot-location key
#: to the suffix used by the ``total_off_ast_*`` / ``off_ast_*_target``
#: aggregate field names.
_SHOT_LOC_TO_LOC: dict[str, str] = {"3p": "3p", "2prim": "rim", "2pmid": "mid"}

#: Points awarded per made shot at each ``_SHOT_LOCS`` index
#: (``RatingUtils.ts:438``, ``shotBonus``).
_SHOT_BONUS: tuple[int, int, int] = (2, 2, 3)


class _ShootingStats(NamedTuple):
    """Location order is at the rim, midrange and three-point range throughout the calculation."""

    made: list[float]
    real_attempts: list[float]
    assisted_pct: list[float]
    assists_totals: list[float]
    assists: list[tuple[str, dict[str, float]]]


def _shooting_stats(stat_set: LineupStatSet, stat_get: Callable[[str], float]) -> _ShootingStats:
    """Keep zero attempts intact for production. Only the assist penalty divides by attempts."""
    made = [stat_get(f"total_off_{loc}_made") for loc in _SHOT_LOCS]
    real_attempts = [stat_get(f"total_off_{loc}_attempts") for loc in _SHOT_LOCS]
    assisted_pct = [stat_get(f"off_{loc}_ast") for loc in _SHOT_LOCS]
    assists_totals = [stat_get(f"total_off_ast_{_SHOT_LOC_TO_LOC[loc]}") for loc in _SHOT_LOCS]
    assists: list[tuple[str, dict[str, float]]] = []
    for loc in _SHOT_LOCS:
        target_field = stat_set.get(f"off_ast_{_SHOT_LOC_TO_LOC[loc]}_target")
        player_map = target_field.get("value") if isinstance(target_field, dict) else None
        assists.append((loc, player_map or {}))

    return _ShootingStats(made, real_attempts, assisted_pct, assists_totals, assists)


def _cap_three_pt_assist_penalty(efg: float, shot_type: int) -> float:
    """Port of the ``buildORtg``-local ``capThreePtAssistPenalty``
    closure (``RatingUtils.ts:559-569``). ``shot_type == 2`` is the 3P
    shot-location index (``_SHOT_LOCS[2] == "3p"``).
    """
    if shot_type == 2:
        # shouldn't penalize 3P shooters for being good! in fact we'll
        # give them a buff if they are really good (capped at 45%):
        elite_3p_buff = min(efg - 0.38 * 1.5, 0.07 * 1.5) if efg > 0.38 * 1.5 else 0.0
        return min(efg, 0.345 * 1.5) - elite_3p_buff
    return efg


class _AssistCredit(NamedTuple):
    """Shooting and passing shares used by both production and the diagnostic report."""

    fgm_minus_assist_penalty: list[float]
    fg_part: float
    team_assist_contrib: float
    team_assisted_efg: float
    capped_efg_by_shot_type: list[float]
    ast_part: list[float]


def _assist_credit(
    shooting: _ShootingStats, roster: dict[str, LineupStatSet], *, fgm: float, q_ast: float, others_efg: float
) -> _AssistCredit:
    """Split credit by shot location, falling back to teammate eFG when the target is unknown."""
    fgm_minus_assist_penalty: list[float] = []
    for ii, player_made in enumerate(shooting.made):
        # (0.5*eFG)*(assisted FGs=FG*assisted)
        player_efg = 0.5 * _SHOT_BONUS[ii] * (player_made / (shooting.real_attempts[ii] or 1.0))
        fgm_minus_assist_penalty.append(
            player_made * (1 - 0.5 * _cap_three_pt_assist_penalty(player_efg, ii) * shooting.assisted_pct[ii])
        )
    fg_part = sum(fgm_minus_assist_penalty)
    # Back-calculate the classic-calc equivalents, for approximate diags display only:
    team_assist_contrib = 1 - fg_part / fgm if fgm > 0 else 0.0
    team_assisted_efg = 2 * (team_assist_contrib / q_ast) if q_ast > 0 else 0.0

    capped_efg_by_shot_type: list[float] = []
    for ii, (shot_loc, player_map) in enumerate(shooting.assists):
        total_efg_count = shooting.assists_totals[ii] or 1.0
        efg_part1 = 0.5 * _SHOT_BONUS[ii]
        total = 0.0
        for player_code, count in player_map.items():
            roster_player = roster.get(player_code)
            field = roster_player.get(f"off_{shot_loc}") if roster_player else None
            # (if we can't find the player, fall back to team eFG for all phases)
            player_efg = efg_part1 * _field_val(field, "value", others_efg / efg_part1)
            total += _cap_three_pt_assist_penalty(player_efg, ii) * count
        capped_efg_by_shot_type.append(total / total_efg_count)
    ast_part = [0.5 * capped_efg_by_shot_type[ii] * shooting.assists_totals[ii] for ii in range(3)]

    return _AssistCredit(
        fgm_minus_assist_penalty, fg_part, team_assist_contrib, team_assisted_efg, capped_efg_by_shot_type, ast_part
    )
