"""Conference tiebreaker procedures for :func:`sportsdataverse.cfb.cfb_standings`.

Data only: each conference's official procedure as a list of rungs, by season, plus the generic
cascade the others use. The standings engine walks the rungs. Import :data:`CONFERENCE_TIEBREAKERS`
from :mod:`sportsdataverse.cfb`.
"""

from __future__ import annotations

from typing import Any

_Rung = dict[str, Any]

# The generic nflseedR-style cascade expressed as a rung list; ``min_depth`` is
# the ``tiebreaker_depth`` gate. There is ONE execution path — the registry
# cascades below are just other rung lists (no ``min_depth``: official
# procedures always run in full).
_GENERIC_CASCADE: list[_Rung] = [
    {"kind": "h2h", "min_depth": 1, "generic": True},
    {"kind": "record_vs_common", "min_depth": 1},
    {"kind": "sov", "min_depth": 2},
    {"kind": "sos", "min_depth": 2},
    {"kind": "conf_pd", "min_depth": 3},
    {"kind": "coin_toss", "min_depth": 0},
]

# Big Ten / ACC / MAC (2024) share one official template (h2h, common opponents,
# order-of-finish descent, pooled opponents' conference win pct, SportSource
# analytics rating, draw).
_P5_TEMPLATE: list[_Rung] = [
    {"kind": "h2h"},
    {"kind": "record_vs_common"},
    {"kind": "record_vs_common_desc", "mode": "order_of_finish", "grouped_ties": True, "common_only": True},
    {"kind": "opp_conf_win_pct"},
    {"kind": "analytics_rating"},
    {"kind": "coin_toss"},
]

# ACC policy effective 2026: head-to-head, SportSource Team Success Ranking,
# draw. Its epoch's ``pool="wins_or_losses"`` admits teams that played an
# alternate number of conference games into the leaders' tier when they match
# the leaders' win OR loss count.
_ACC_2026: list[_Rung] = [{"kind": "h2h"}, {"kind": "analytics_rating"}, {"kind": "coin_toss"}]

# MAC 2024 (getsomemaction.com/news/2024/9/18/mac-announces-new-football-tiebreaker-policies.aspx;
# the linked full PDF, now gone, is quoted step for step by ESPN on 2024-11-06):
# the shared template, with SportSource after order of finish and opponents' win pct.
# MAC 2025 (getsomemaction.com/sports/2025/11/12/FB_1112255434.aspx) moves the
# SportSource Analytics Team Rating Score up to follow record vs common opponents.
_MAC_2025: list[_Rung] = [
    {"kind": "h2h"},
    {"kind": "record_vs_common"},
    {"kind": "analytics_rating"},
    {"kind": "record_vs_common_desc", "mode": "order_of_finish", "grouped_ties": True, "common_only": True},
    {"kind": "opp_conf_win_pct"},
    {"kind": "coin_toss"},
]

# American: head-to-head, the CFP-ranked final-week clause, the conference's
# metric composite (supply it as ``tiebreaker_data["analytics_ratings"]``),
# record vs common opponents.
_AMERICAN_OFFICIAL: list[_Rung] = [
    {"kind": "h2h"},
    {"kind": "cfp_ranked_final_week"},
    {"kind": "analytics_rating"},
    {"kind": "record_vs_common"},
    {"kind": "coin_toss"},
]

# Conference USA 2024 (the policy PDF as first posted on 2024-09-19, archived
# 2024-11-11): head-to-head, CFP-ranked final-week clause, metric composite,
# multi-year Academic Progress Rate (``tiebreaker_data["apr"]``), draw. Its
# SportSource+KPI-only composite step is folded into the composite you supply.
_CUSA_2024: list[_Rung] = [
    {"kind": "h2h"},
    {"kind": "cfp_ranked_final_week"},
    {"kind": "analytics_rating"},
    {"kind": "apr"},
    {"kind": "coin_toss"},
]

# Conference USA 2025 (the handbook text that replaced the PDF at the same URL,
# created 2025-08-28): head-to-head, record vs common conference opponents,
# record vs common opponents from the top of the standings down (a tied group of
# opponents taken collectively), average computer ranking (supply it as
# ``tiebreaker_data["analytics_ratings"]``), opponents' combined conference win
# pct, coin toss. ``ponytail:`` its "unequal number of games against the tied
# group -> advance" clause is not separate code: with ``common_only`` every tied
# team played every team in the group, so counts differ only for an opponent met
# twice in the regular season.
_CUSA_2025: list[_Rung] = [
    {"kind": "h2h"},
    {"kind": "record_vs_common"},
    {"kind": "record_vs_common_desc", "mode": "order_of_finish", "grouped_ties": True, "common_only": True},
    {"kind": "analytics_rating"},
    {"kind": "opp_conf_win_pct"},
    {"kind": "coin_toss"},
]

# Mountain West: berth ties go straight to the metric composite; head-to-head
# is the fallback when no composite is supplied.
_MW_OFFICIAL: list[_Rung] = [{"kind": "analytics_rating"}, {"kind": "h2h"}, {"kind": "coin_toss"}]

# Sun Belt (division format): head-to-head, divisional win pct, descent with
# grouped ties, record vs common opponents, CFP-ranked final-week clause,
# computer-ranking composite.
_SUNBELT_OFFICIAL: list[_Rung] = [
    {"kind": "h2h"},
    {"kind": "div_pct"},
    {"kind": "record_vs_common_desc", "mode": "order_of_finish", "grouped_ties": True},
    {"kind": "record_vs_common"},
    {"kind": "cfp_ranked_final_week"},
    {"kind": "analytics_rating"},
    {"kind": "coin_toss"},
]


# Pac-12 2026 (pac-12.com release 2026-09-03). 3+ teams: head-to-head only "if every tied team has played one another"
# (no defeated-all), all common opponents, next-highest common opponent descent, opponents' win pct, SportSource, toss.
# 2 teams: head-to-head, descent, all common opponents, CFP ranking of the Tuesday before week 13, SportSource, toss.
# ``ponytail:`` "common opponent" = played by every tied team (``common_only``; pre-2024 wording; 2026 leaves it open).
_PAC12_DESC: _Rung = {
    "kind": "record_vs_common_desc",
    "mode": "next_highest",
    "grouped_ties": True,
    "common_only": True,
}
_PAC12_2026: list[_Rung] = [{"kind": "h2h", "round_robin_only": True}, {"kind": "record_vs_common"}, _PAC12_DESC]
_PAC12_2026 += [{"kind": "opp_conf_win_pct"}, {"kind": "analytics_rating"}, {"kind": "coin_toss"}]
_PAC12_2026_TWO_TEAM: list[_Rung] = [{"kind": "h2h"}, _PAC12_DESC, {"kind": "record_vs_common"}]
_PAC12_2026_TWO_TEAM += [{"kind": "cfp_ranking"}, {"kind": "analytics_rating"}, {"kind": "coin_toss"}]


def _epoch(
    rungs: list[_Rung], start: int = 0, pool: str | None = None, two_team: list[_Rung] | None = None
) -> dict[str, Any]:
    return {"from": start, "rungs": rungs, "pool": pool, "two_team": two_team}


#: Official conference tiebreaker procedures, mirroring cfbseedR 0.2.0's
#: ``CONFERENCE_TIEBREAKERS``: conference -> list of season-scoped epochs
#: ``{"from": <first season>, "rungs": [<rung dict>, ...], "pool": <str|None>, "two_team": [...] | None}``
#: (``two_team``, set only by the Pac-12 2026 epoch, replaces ``rungs`` once two teams remain tied).
#: :func:`cfb_standings` applies the epoch with the largest ``from`` not
#: exceeding the season being ranked (unknown season = current rules). The
#: cross-language parity fixtures under ``tests/fixtures/seedr/`` pin the
#: semantics. Conferences not registered here use the generic cascade.
CONFERENCE_TIEBREAKERS: dict[str, list[dict[str, Any]]] = {
    "SEC": [
        _epoch(
            [
                {"kind": "h2h"},
                {"kind": "record_vs_common"},
                {"kind": "record_vs_common_desc", "mode": "order_of_finish", "grouped_ties": True, "common_only": True},
                {"kind": "opp_conf_win_pct"},
                {"kind": "capped_scoring_margin", "off_cap": 42, "def_cap": 48},
                {"kind": "coin_toss"},
            ]
        )
    ],
    "Big Ten": [_epoch(_P5_TEMPLATE)],
    "ACC": [_epoch(_P5_TEMPLATE), _epoch(_ACC_2026, 2026, pool="wins_or_losses")],
    "MAC": [_epoch(_P5_TEMPLATE), _epoch(_MAC_2025, 2025)],
    "Mid-American": [_epoch(_P5_TEMPLATE), _epoch(_MAC_2025, 2025)],  # cfbfastR schedule naming for the MAC
    "Big 12": [
        _epoch(
            [
                {"kind": "h2h"},
                {"kind": "record_vs_common"},
                {"kind": "record_vs_common_desc", "mode": "next_highest", "grouped_ties": True, "common_only": True},
                {"kind": "opp_conf_win_pct"},
                {"kind": "total_wins", "fcs_cap": 1},
                {"kind": "analytics_rating"},
                {"kind": "coin_toss"},
            ]
        )
    ],
    "American Athletic": [_epoch(_AMERICAN_OFFICIAL)],
    "American": [_epoch(_AMERICAN_OFFICIAL)],
    "Conference USA": [_epoch(_CUSA_2024), _epoch(_CUSA_2025, 2025)],
    "Mountain West": [_epoch(_MW_OFFICIAL)],
    "Sun Belt": [_epoch(_SUNBELT_OFFICIAL)],
    "Pac-12": [_epoch(_GENERIC_CASCADE), _epoch(_PAC12_2026, 2026, two_team=_PAC12_2026_TWO_TEAM)],
}


#: Full-name / alternate spellings (the ones :func:`cfb_playoff_seeds` accepts) -> the
#: registered key, so a cfbd-style ``"Sun Belt Conference"`` still gets the Sun Belt procedure.
_CONF_ALIASES: dict[str, str] = {
    "Southeastern Conference": "SEC",
    "Big Ten Conference": "Big Ten",
    "Atlantic Coast Conference": "ACC",
    "Big 12 Conference": "Big 12",
    "American Athletic Conference": "American Athletic",
    "American Conference": "American Athletic",
    "CUSA": "Conference USA",
    "Mid-American Conference": "MAC",
    "Mountain West Conference": "Mountain West",
    "Sun Belt Conference": "Sun Belt",
    "Pac-12 Conference": "Pac-12",
}


def _conf_rules(conf_name: str, season: int | None) -> tuple[list[_Rung], str | None, list[_Rung] | None]:
    """(rungs, pool, two_team) for one conference-season; unregistered -> the generic cascade."""
    epochs = CONFERENCE_TIEBREAKERS.get(conf_name) or CONFERENCE_TIEBREAKERS.get(_CONF_ALIASES.get(conf_name, ""))
    if not epochs:
        return _GENERIC_CASCADE, None, None
    eligible = [e for e in epochs if season is None or e["from"] <= season] or epochs[:1]
    e = max(eligible, key=lambda x: x["from"])
    return e["rungs"], e.get("pool"), e.get("two_team")
