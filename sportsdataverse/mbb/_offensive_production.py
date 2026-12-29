"""College offensive possessions and points produced, in RatingUtils calculation order."""

from __future__ import annotations

from collections.abc import Callable
from typing import NamedTuple

from sportsdataverse.mbb._offensive_shooting import (
    _SHOT_BONUS,
    _ShootingStats,
    _AssistCredit,
    _assist_credit,
)
from sportsdataverse.mbb.mbb_lineup_stats import LineupStatSet, _num

#: Arbitrary/guess constant from the original (NBA box scores) paper: the
#: possession is retained ~7% of the time without an off. rebound. Verbatim
#: from ``RatingUtils.ts:324`` (``RatingUtils.retainPossWithReboundRate``).
RETAIN_POSS_WITH_REBOUND_RATE: float = 1.07


def _sum_by(values: list[float], fn: Callable[[float, int], float]) -> float:
    """Index-aware sum, port of the ``buildORtg``-local ``sumBy`` closure
    (``RatingUtils.ts:416-418``, a version of ``_.sumBy`` that also passes
    the index).
    """
    return sum(fn(x, ii) for ii, x in enumerate(values))


class _FreeThrowCredit(NamedTuple):
    attempts_to_possessions: float
    miss_both: float
    scoring_possessions: float
    team_hit_one_plus: float
    team_scoring_possessions: float


def _free_throw_credit(
    *,
    fta: float,
    ftm: float,
    team_poss: float,
    team_tov: float,
    team_fga: float,
    team_orb: float,
    team_ftm: float,
    team_fta: float,
    team_fgm: float,
) -> _FreeThrowCredit:
    """Estimate scoring possessions using observed team free-throw usage."""
    # We have the actual number of possessions, so we can do better than the legacy 0.475:
    actual_ft_poss = max(team_poss - (team_tov + team_fga - team_orb), 1.0 if fta > 0 else 0.0)
    actual_fta_to_poss = actual_ft_poss / (team_fta or 1.0)

    prob_miss_both_ft = (1 - ftm / fta) ** 2 if fta > 0 else 0.0
    ft_part = (1 - prob_miss_both_ft) * actual_fta_to_poss * fta if fta > 0 else 0.0

    # RatingUtils.ts:627 yields NaN for observed 0/0. Both scoring formulas
    # guard on attempts > 0, so only the diagnostic carries this value.
    team_prob_hit_1plus_ft = float("nan") if team_fta == team_ftm == 0 else 1 - (1 - team_ftm / team_fta) ** 2
    team_scoring_poss = team_fgm + team_prob_hit_1plus_ft * team_fta * actual_fta_to_poss if team_fta > 0 else 0.0

    return _FreeThrowCredit(actual_fta_to_poss, prob_miss_both_ft, ft_part, team_prob_hit_1plus_ft, team_scoring_poss)


class _ReboundCredit(NamedTuple):
    team_orb_pct: float
    num_team_plays: float
    team_play_pct: float
    credit_to_rebounder: float
    credit_to_scorer: float
    team_orb_weight: float
    team_score_rebound_pct: float
    team_orb_contrib: float


def _rebound_credit(
    *,
    team_orb: float,
    opponent_drb: float,
    roster_orb: float,
    team_fga: float,
    team_fta: float,
    team_tov: float,
    actual_fta_to_poss: float,
    team_scoring_poss: float,
) -> _ReboundCredit:
    """Allocate offensive rebound credit between the rebounder and the scorer."""
    team_orb_pct = team_orb / (team_orb + opponent_drb) if (team_orb + opponent_drb) > 0 else 0.0
    num_team_plays = team_fga + team_fta * actual_fta_to_poss + team_tov
    team_play_pct = team_scoring_poss / num_team_plays if num_team_plays > 0 else 0.0

    credit_to_rebounder = (1 - team_orb_pct) * team_play_pct
    credit_to_scorer = team_orb_pct * (1 - team_play_pct)
    team_orb_weight_denom = credit_to_rebounder + credit_to_scorer
    team_orb_weight = credit_to_rebounder / team_orb_weight_denom if team_orb_weight_denom > 0 else 0.0

    team_score_rebound_pct = (roster_orb * team_play_pct) / team_scoring_poss if team_scoring_poss > 0 else 0.0
    team_orb_contrib = team_orb_weight * team_score_rebound_pct
    return _ReboundCredit(
        team_orb_pct=team_orb_pct,
        num_team_plays=num_team_plays,
        team_play_pct=team_play_pct,
        credit_to_rebounder=credit_to_rebounder,
        credit_to_scorer=credit_to_scorer,
        team_orb_weight=team_orb_weight,
        team_score_rebound_pct=team_score_rebound_pct,
        team_orb_contrib=team_orb_contrib,
    )


class _ShotProduction(NamedTuple):
    rim_poss: float
    mid_poss: float
    three_poss: float
    rim_pts_prod: float
    mid_pts_prod: float
    three_pts_prod: float
    pprod_fg_part: float
    pprod_ast_part: float
    ast_three_pprod: float
    ast_two_pprod: float
    ast_two_poss: float
    ast_three_poss: float


def _shot_production(
    *,
    made: list[float],
    real_attempts: list[float],
    fgm_minus_assist_penalty: list[float],
    ast_part: list[float],
    team_orb_contrib: float,
    team_orb_pct: float,
) -> _ShotProduction:
    """Keep shot-location possessions and points on the same rebound-adjusted basis."""
    shot_poss_decomp = [
        fgm_minus_assist_penalty[ii] * (1 - team_orb_contrib)
        + (real_attempts[ii] - made[ii]) * (1 - RETAIN_POSS_WITH_REBOUND_RATE * team_orb_pct)
        for ii in range(3)
    ]
    rim_poss, mid_poss, three_poss = shot_poss_decomp

    pprod_fg_part = _sum_by(fgm_minus_assist_penalty, lambda f, ii: f * _SHOT_BONUS[ii])

    pprod_fg_decomp = [fgm_minus_assist_penalty[ii] * _SHOT_BONUS[ii] * (1 - team_orb_contrib) for ii in range(3)]
    rim_pts_prod, mid_pts_prod, three_pts_prod = pprod_fg_decomp

    pprod_ast_part = _sum_by(ast_part, lambda a, ii: _SHOT_BONUS[ii] * a)

    ast_three_pprod = ast_part[2] * _SHOT_BONUS[2] * (1 - team_orb_contrib)
    ast_two_pprod = (pprod_ast_part - ast_three_pprod) * (1 - team_orb_contrib)
    ast_two_poss = (ast_part[0] + ast_part[1]) * (1 - team_orb_contrib)
    ast_three_poss = ast_part[2] * (1 - team_orb_contrib)
    return _ShotProduction(
        rim_poss=rim_poss,
        mid_poss=mid_poss,
        three_poss=three_poss,
        rim_pts_prod=rim_pts_prod,
        mid_pts_prod=mid_pts_prod,
        three_pts_prod=three_pts_prod,
        pprod_fg_part=pprod_fg_part,
        pprod_ast_part=pprod_ast_part,
        ast_three_pprod=ast_three_pprod,
        ast_two_pprod=ast_two_pprod,
        ast_two_poss=ast_two_poss,
        ast_three_poss=ast_three_poss,
    )


class _OffensiveBox(NamedTuple):
    fga: float
    fgm: float
    ftm: float
    fta: float
    ast: float
    tov: float
    orb: float
    fg2pm: float
    fg3pm: float
    off_poss: float
    def_sos: float
    team_ast: float
    team_fgm: float
    team_fga: float
    team_ftm: float
    team_fta: float
    team_pts: float
    team_tov: float
    team_3pm: float
    team_poss: float
    team_orb: float
    opponent_drb: float
    roster_orb: float


def _team_free_throw_attempts(stat_set: LineupStatSet) -> float:
    """Only an observed zero in both counters supports the no-attempt diagnostic."""
    attempts = _num(stat_set, "team_total_off_fta", 0.0)
    if attempts == 0:
        for key in ("team_total_off_fta", "team_total_off_ftm"):
            field = stat_set.get(key)
            value = field.get("value") if isinstance(field, dict) else None
            if not isinstance(value, (int, float)) or isinstance(value, bool) or value != 0:
                raise ZeroDivisionError("float division by zero")
    return attempts


def _offensive_box(
    stat_set: LineupStatSet,
    roster: dict[str, LineupStatSet],
    extra_team_stat_info: LineupStatSet,
    stat_get: Callable[[str], float],
    avg_efficiency: float,
) -> _OffensiveBox:
    unblamed_tovs = max(
        _num(extra_team_stat_info, "total_off_to", 0.0) - _num(extra_team_stat_info, "sum_total_off_to", 0.0),
        0.0,
    )
    unblamed_tovs_player = 0.2 * unblamed_tovs * stat_get("off_team_poss_pct")

    # TODO (upstream): regress this to bigger samples (RatingUtils.ts:495).
    team_orb = _num(stat_set, "team_total_off_orb", 0.0)
    sum_players_orb = sum(_num(p, "total_off_orb", 0.0) for p in roster.values())
    global_orb = sum(_num(p, "team_total_off_orb", 0.0) for p in roster.values()) / 5.0

    return _OffensiveBox(
        fga=_num(stat_set, "total_off_fga", 0.0),
        fgm=stat_get("total_off_fgm"),
        ftm=stat_get("total_off_ftm"),
        fta=_num(stat_set, "total_off_fta", 0.0),
        ast=_num(stat_set, "total_off_assist", 0.0),
        tov=stat_get("total_off_to") + unblamed_tovs_player,
        orb=_num(stat_set, "total_off_orb", 0.0),
        fg2pm=stat_get("total_off_2p_made"),
        fg3pm=stat_get("total_off_3p_made"),
        off_poss=stat_get("off_poss"),
        def_sos=_num(stat_set, "def_adj_opp", avg_efficiency),
        team_ast=_num(stat_set, "team_total_off_assist", 0.0),
        team_fgm=stat_get("team_total_off_fgm"),
        team_fga=_num(stat_set, "team_total_off_fga", 0.0),
        team_ftm=stat_get("team_total_off_ftm"),
        team_fta=_team_free_throw_attempts(stat_set),
        team_pts=stat_get("team_total_off_pts"),
        team_tov=stat_get("team_total_off_to"),
        team_3pm=stat_get("team_total_off_3p_made"),
        team_poss=stat_get("team_total_off_poss"),
        team_orb=team_orb,
        opponent_drb=_num(stat_set, "oppo_total_def_drb", 0.0),
        roster_orb=team_orb * (sum_players_orb / (global_orb or 1.0)),
    )


class _AssistProduction(NamedTuple):
    pts_from_fg: float
    e_fg: float
    team_pts_from_fg: float
    others_fga: float
    others_fgm: float
    others_ast: float
    q_ast_classic: float
    q_ast: float
    team_assist_contrib_classic: float
    fg_part_classic: float
    ast_part_classic: float
    credit: _AssistCredit


def _assist_production(
    box: _OffensiveBox, shooting: _ShootingStats, roster: dict[str, LineupStatSet]
) -> _AssistProduction:
    """Credit made shots directly and via assists, retaining the classic display values."""
    pts_from_fg = 2 * box.fg2pm + 3 * box.fg3pm
    e_fg = pts_from_fg / (2 * box.fga) if box.fga > 0 else 0.0
    team_pts_from_fg = box.team_pts - box.team_ftm
    others_fga = box.team_fga - box.fga
    others_fgm = box.team_fgm - box.fgm
    others_ast = box.team_ast - box.ast
    others_efg = (team_pts_from_fg - pts_from_fg) / (2 * others_fga) if others_fga > 0 else 0.0

    # don't use q_ast_classic except for display (inaccurate at scale, upstream comment)
    q_ast_classic = 1.14 * (others_ast / box.team_fgm) if box.team_fgm > 0 else 0.0
    q_ast = (
        (_sum_by(shooting.made, lambda player_made, ii: shooting.assisted_pct[ii] * player_made) / box.fgm)
        if box.fgm > 0
        else 0.0
    )

    team_assist_contrib_classic = 0.5 * e_fg * q_ast
    fg_part_classic = box.fgm * (1 - team_assist_contrib_classic)
    ast_part_classic = 0.5 * ((team_pts_from_fg - pts_from_fg) / (2 * others_fga)) * box.ast if others_fga > 0 else 0.0

    credit = _assist_credit(shooting, roster, fgm=box.fgm, q_ast=q_ast, others_efg=others_efg)
    return _AssistProduction(
        pts_from_fg=pts_from_fg,
        e_fg=e_fg,
        team_pts_from_fg=team_pts_from_fg,
        others_fga=others_fga,
        others_fgm=others_fgm,
        others_ast=others_ast,
        q_ast_classic=q_ast_classic,
        q_ast=q_ast,
        team_assist_contrib_classic=team_assist_contrib_classic,
        fg_part_classic=fg_part_classic,
        ast_part_classic=ast_part_classic,
        credit=credit,
    )


class _OffensivePossessions(NamedTuple):
    free_throws: _FreeThrowCredit
    rebounds: _ReboundCredit
    orb_part: float
    sc_poss: float
    sc_poss_classic: float
    fgx_poss: float
    ftx_poss: float
    tot_poss: float


def _offensive_possessions(box: _OffensiveBox, assists: _AssistProduction) -> _OffensivePossessions:
    free_throws = _free_throw_credit(
        fta=box.fta,
        ftm=box.ftm,
        team_poss=box.team_poss,
        team_tov=box.team_tov,
        team_fga=box.team_fga,
        team_orb=box.team_orb,
        team_ftm=box.team_ftm,
        team_fta=box.team_fta,
        team_fgm=box.team_fgm,
    )
    rebounds = _rebound_credit(
        team_orb=box.team_orb,
        opponent_drb=box.opponent_drb,
        roster_orb=box.roster_orb,
        team_fga=box.team_fga,
        team_fta=box.team_fta,
        team_tov=box.team_tov,
        actual_fta_to_poss=free_throws.attempts_to_possessions,
        team_scoring_poss=free_throws.team_scoring_possessions,
    )
    orb_part = box.orb * rebounds.team_orb_weight * rebounds.team_play_pct

    sc_poss = (assists.credit.fg_part + sum(assists.credit.ast_part) + free_throws.scoring_possessions) * (
        1 - rebounds.team_orb_contrib
    ) + orb_part
    # (legacy assist code)
    sc_poss_classic = (assists.fg_part_classic + assists.ast_part_classic + free_throws.scoring_possessions) * (
        1 - rebounds.team_orb_contrib
    ) + orb_part

    # Note: this is the main vector for leaking poss (more noticeable in small samples)
    fgx_poss = (box.fga - box.fgm) * (1 - RETAIN_POSS_WITH_REBOUND_RATE * rebounds.team_orb_pct)
    ftx_poss = free_throws.miss_both * free_throws.attempts_to_possessions * box.fta if box.fta > 0 else 0.0
    tot_poss = sc_poss + fgx_poss + ftx_poss + box.tov
    return _OffensivePossessions(
        free_throws=free_throws,
        rebounds=rebounds,
        orb_part=orb_part,
        sc_poss=sc_poss,
        sc_poss_classic=sc_poss_classic,
        fgx_poss=fgx_poss,
        ftx_poss=ftx_poss,
        tot_poss=tot_poss,
    )


class _PointsProduced(NamedTuple):
    shots: _ShotProduction
    other_efg: float
    other_pts_per_fgm: float
    pprod_ast_part_classic: float
    team_fts_hit_1plus: float
    team_pts_per_score: float
    pprod_orb_part: float
    pprod: float
    o_rtg_classic: float


def _points_produced(
    box: _OffensiveBox, shooting: _ShootingStats, assists: _AssistProduction, poss: _OffensivePossessions
) -> _PointsProduced:
    shots = _shot_production(
        made=shooting.made,
        real_attempts=shooting.real_attempts,
        fgm_minus_assist_penalty=assists.credit.fgm_minus_assist_penalty,
        ast_part=assists.credit.ast_part,
        team_orb_contrib=poss.rebounds.team_orb_contrib,
        team_orb_pct=poss.rebounds.team_orb_pct,
    )
    pprod_fg_part_classic = assists.pts_from_fg * (1 - assists.team_assist_contrib_classic)
    other_efg = (
        (box.team_fgm - box.fgm + 0.5 * (box.team_3pm - box.fg3pm)) / assists.others_fga
        if assists.others_fga > 0
        else 0.0
    )
    other_pts_per_fgm = (
        (assists.team_pts_from_fg - assists.pts_from_fg) / assists.others_fgm if assists.others_fgm > 0 else 0.0
    )
    pprod_ast_part_classic = 0.5 * other_efg * box.ast * other_pts_per_fgm
    team_fts_hit_1plus = (
        poss.free_throws.team_hit_one_plus * poss.free_throws.attempts_to_possessions * box.team_fta
        if box.team_fta > 0
        else 0.0
    )
    team_pts_per_score = (
        box.team_pts / (box.team_fgm + team_fts_hit_1plus) if (box.team_fgm + team_fts_hit_1plus) > 0 else 0.0
    )
    pprod_orb_part = box.orb * poss.rebounds.team_orb_weight * poss.rebounds.team_play_pct * team_pts_per_score

    pprod = (shots.pprod_fg_part + shots.pprod_ast_part + box.ftm) * (
        1 - poss.rebounds.team_orb_contrib
    ) + pprod_orb_part
    # Legacy assist algo:
    pprod_classic = (pprod_fg_part_classic + pprod_ast_part_classic + box.ftm) * (
        1 - poss.rebounds.team_orb_contrib
    ) + pprod_orb_part
    tot_poss_classic = poss.sc_poss_classic + poss.fgx_poss + poss.ftx_poss + box.tov
    o_rtg_classic = 100 * (pprod_classic / tot_poss_classic) if poss.tot_poss > 0 else 0.0
    return _PointsProduced(
        shots=shots,
        other_efg=other_efg,
        other_pts_per_fgm=other_pts_per_fgm,
        pprod_ast_part_classic=pprod_ast_part_classic,
        team_fts_hit_1plus=team_fts_hit_1plus,
        team_pts_per_score=team_pts_per_score,
        pprod_orb_part=pprod_orb_part,
        pprod=pprod,
        o_rtg_classic=o_rtg_classic,
    )
