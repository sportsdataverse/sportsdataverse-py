"""Individual offensive/defensive rating (Dean-Oliver ORtg/DRtg + Adj Rtg+ productivity).

Faithful port of hoop-explorer's ``RatingUtils``
(`Alex-At-Home/cbb-on-off-analyzer <https://github.com/Alex-At-Home/cbb-on-off-analyzer>`_
``src/utils/stats/RatingUtils.ts``, 2260 LOC). Task 2.2 (Phase 2) ported
:func:`build_o_rtg` -- the ``buildORtg`` static method
(``RatingUtils.ts:398``) -- which derives an individual player's offensive
rating (points produced per 100 individual possessions, from box-score
points produced over individual possessions) plus the
"Adj Rtg+" (SoS + usage adjusted efficiency above replacement) used
downstream as a RAPM prior (Phase 3). Task 2.3 adds the defensive
counterpart :func:`build_d_rtg` (``buildDRtg``), the Net-Points breakdown
:func:`build_net_points` (``buildNetPoints``), the missing-possession
correction :func:`adjust_off_rating_stats` (``adjustOffRatingStats``), and
promotes :func:`build_productivity` (``buildProductivity``) to public.

Apache-2.0 third-party port — see the ``NOTICE`` file at the repository root for the upstream copyright and full attribution.

**Signature note -- brief vs. TS (TS governs).** The Phase-2 plan's brief
sketch for this task (``.superpowers/sdd/hoop-explorer-port/task-2.2-brief.md``)
proposed a ``build_o_rtg(player, roster_stats_by_code, team_stats,
avg_efficiency, *, adjust_for_luck=False, override_adjusted=False)`` stub
with a 2-tuple return. That stub does not match ``buildORtg``'s actual
6-positional-arg / 5-tuple contract (no ``adjust_for_luck`` parameter exists
anywhere in ``RatingUtils.ts``; ``calc_diags``/``override_adjusted`` are
required booleans, not defaulted keyword-only flags). Per the task's own
governing rule ("where brief and TS disagree, TS governs") and per
the surprise #1 (getting the ``(calc_diags, override_adjusted)`` flag
pair wrong only silently diverges the 2nd/3rd oracle assertions, not the
1st), this module mirrors ``buildORtg``'s actual TS signature verbatim,
snake-cased:

``build_o_rtg(stat_set, roster_stats_by_code, extra_team_stat_info,
avg_efficiency, calc_diags, override_adjusted) -> (o_rtg, adj_o_rtg,
raw_o_rtg, raw_adj_o_rtg, o_rtg_diags)`` -- a 5-tuple, matching
``RatingUtils.ts:398-411``'s own destructured return shape.

**Diagnostics dict key naming.** ``o_rtg_diags`` (the ``ORtgDiagnostics``
return slot) keeps its field names **exactly as declared in the TS
``ORtgDiagnostics`` type** (``RatingUtils.ts:12-131``, e.g. ``rawFga``,
``SD_at_Usage``, ``adjORtgPlus``) rather than snake-casing them. This is a
deliberate data-contract decision, not an oversight: those keys are the
oracle projection validated bit-for-bit against
``tests/fixtures/hoop_explorer/rating_utils_snap.json`` (the
``"RatingUtils - buildORtg 1"`` snapshot entry) and
``sample-data/sampleOrtgDiagnostics.ts`` -- introducing a translation layer
between the Python dict and the vendored oracle fixture would itself be a
source of transcription bugs, and every other Phase-1/2 pass-through
``LineupStatSet``-shaped dict in this port (e.g. ``off_ppp``,
``total_off_fga``) is likewise kept verbatim rather than renamed. Only the
*function/parameter* surface (``build_o_rtg``, ``roster_stats_by_code``,
``stat_set``, ...) is snake_case, per the project's Python API convention.

Ported behavior (``RatingUtils.ts`` anchors):

- ``REPLACEMENT_LEVEL`` = ``0.92`` (``RatingUtils.ts:321``,
  ``RatingUtils.Replacement_Level``) and
  ``RETAIN_POSS_WITH_REBOUND_RATE`` = ``1.07`` (``RatingUtils.ts:324``,
  ``RatingUtils.retainPossWithReboundRate``) are copied verbatim as module
  constants.
- :func:`_build_off_overrides` -- private port of ``buildOffOverrides``
  (``RatingUtils.ts:329-393``). Computes the manual-shooting-override deltas
  (``off_3p``/``off_2p``/``off_ft``/``off_to`` value vs. ``old_value``) and
  projects them onto the raw made/attempt/points/turnover fields
  ``build_o_rtg`` consumes when ``override_adjusted=True``. Kept private
  (leading underscore) for this task -- Task 2.3 owns deciding whether to
  promote it to a public ``build_off_overrides`` (the upstream jest test
  covers it directly via inline ``toEqual`` literals, not a
  ``rating_utils_snap.json`` entry, so it isn't this task's oracle gate) --
  but the math is ported verbatim now since ``build_o_rtg`` cannot compute
  its 2nd/3rd progressive-override oracle assertions without it.
- :func:`build_productivity` -- **public** (promoted) port of
  ``buildProductivity`` (``RatingUtils.ts:963-990``, Dean Oliver's "PUE" with
  diagnostics). Turns ``(ORtg, o_adj, usage, avgEfficiency)`` into
  ``{Adj_ORtg, Adj_ORtgPlus, Usage_Bonus, SoS_Bonus}``. Per the report, this function has **no direct jest test** -- it is only exercised
  indirectly through ``buildORtg``, ``buildDRtg``'s sibling
  ``adjustOffRatingStats``, and (in Task 2.3) :func:`build_d_rtg` /
  :func:`adjust_off_rating_stats`. Task 2.2 kept it private
  (``_build_productivity``) pending the promotion decision; Task 2.3
  promotes it to public because it is the documented **RAPM prior source for
  Phase 3** (a *different* Python module will need to import it across
  package boundaries -- Python's private-name convention, not the TS
  source's own visibility, gates this decision. ``buildProductivity`` is
  itself only called from within ``RatingUtils.ts``, so this is a Python
  packaging call, not a TS-parity one).
- :func:`build_o_rtg` -- the full ``buildORtg`` possession-chain port
  (``RatingUtils.ts:398-960``): points-produced decomposition (FG/AST/FT/ORB
  parts, with both the "classic" and the new per-shot-location assisted-eFG
  algorithms retained side by side, matching upstream), possession
  decomposition (``ScPoss``/``FGxPoss``/``FTxPoss``/``TotPoss``), the
  Dean-Oliver ``ORtg`` = ``100 * PProd / TotPoss``, usage, SD-based
  diagnostics (``SD_at_Usage`` etc., upstream-flagged "not used any more"
  but preserved for parity), and the recursive un-overridden
  raw-value pass when ``override_adjusted=True``.
- :func:`_build_def_overrides` -- private port of ``buildDefOverrides``
  (``RatingUtils.ts:1237-1249``). ``buildDRtg``'s own override source --
  **not** the same helper as :func:`_build_off_overrides` (confirmed by
  reading the TS: ``buildDefOverrides`` is a separate, already
  ``private static`` method in the TS class itself, only projecting the 3P
  defensive-shooting override onto ``oppo_total_def_pts``/
  ``oppo_total_def_fgm``). Kept private -- the TS source itself marks it
  private, so there is no promotion question here.
- :func:`build_d_rtg` -- the full ``buildDRtg`` port (``RatingUtils.ts:1252-1485``),
  the headline addition: individual defensive rating (Dean-Oliver
  ``DRtg``) + diagnostics, mirroring :func:`build_o_rtg`'s structure
  (``stat_get`` closure, ``calc_diags``/``override_adjusted`` flag pair,
  recursive un-overridden raw-value pass) but over a simpler
  ``(stat_set, avg_efficiency, calc_diags, override_adjusted)`` signature
  (no roster/extra-team-stat args -- confirmed against the TS, per the surprise #2). **Every division in ``buildDRtg`` is
  guard-ternary'd** (``x > 0 ? a/b : 0``) -- unlike :func:`build_o_rtg`,
  this function introduces **zero** new unguarded-division landmines (see
  the landmine list below, which stays at 3 entries plus one added by
  :func:`adjust_off_rating_stats`, not by this function).
- :func:`build_net_points` -- port of ``buildNetPoints``
  (``RatingUtils.ts:1036-1234``), decomposing :func:`build_o_rtg` /
  :func:`build_d_rtg`'s diagnostics dicts into a Net-Points breakdown (by
  shot location, assists, FT, TO, ORB, volume/usage bonus, SoS bonus, and a
  RAPM "WOWY" -- with-or-without-you -- delta on both sides). Uses a
  dedicated nullish-coalesce helper (:func:`_nullish`) for the two spots
  (``RatingUtils.ts:1049,1119-1120,1143``) where the TS uses ``??`` rather
  than ``||`` -- an explicit ``0`` RAPM value must NOT be treated as absent,
  which ``_field_val``'s falsy-coalesce would get wrong.
- :func:`adjust_off_rating_stats` -- port of ``adjustOffRatingStats``
  (``RatingUtils.ts:993-1033``), which mutates an ``ORtgDiagnostics`` dict
  in place to apply a pts/possession correction factor (used when a lineup
  sample is missing possessions) and recomputes the productivity fields via
  :func:`build_productivity` -- reused, not re-derived, per the surprise #2. Python dict mutation-in-place mirrors the TS's mutation of
  ``mutableORtg`` directly.

**Known unguarded-division landmines (preserved for fidelity).** Several TS
expressions divide without a ``|| 1`` safety net and rely on JS's
``x / 0 -> Infinity`` / ``0 / 0 -> NaN`` semantics rather than raising:

1. ``Team_Prob_Hit_1plus_FT = 1 - (1 - Team_FTM / Team_FTA) ** 2``
   (``RatingUtils.ts:627``, no guard on ``Team_FTA``).
2. ``_build_off_overrides``'s
   ``extra_tos = (adj_new_to_pct * curr_poss - old_tos) / (1 - adj_new_to_pct)``
   (``RatingUtils.ts:347``, unguarded when ``adj_new_to_pct == 1``, though
   the cap to ``0.9`` just above makes the zero denominator unreachable in
   practice -- the *expression* itself carries no guard).
3. ``o_adj = avgEfficiency / Def_SOS`` (``RatingUtils.ts:789``, no guard on
   ``Def_SOS``). ``Def_SOS`` falls back to ``avg_efficiency`` when
   ``def_adj_opp`` is absent or falsy (the ``|| avgEfficiency`` coalesce at
   ``RatingUtils.ts:463`` -- note a ``{"value": 0}`` is *also* falsy and
   folds to the fallback), so the zero denominator is reachable only when
   the caller passes ``avg_efficiency == 0`` itself -- but the expression
   carries no guard.
4. :func:`adjust_off_rating_stats`'s ``o_adj = mutable_o_rtg["avgEff"] /
   mutable_o_rtg["defSos"] or 1`` (``RatingUtils.ts:1008,1027`` -- the same
   ``avgEff / Def_SOS`` computation as landmine 3, recomputed twice more at
   this call site since ``adjustOffRatingStats`` re-derives ``o_adj`` rather
   than threading it through). Same reachability analysis as landmine 3:
   only reachable when a diagnostics dict carries ``defSos == 0``, which
   only happens if the original :func:`build_o_rtg` call was itself given
   ``avg_efficiency == 0`` (since ``def_adj_opp`` falls back to
   ``avg_efficiency``, never to a literal ``0``, when absent).

Python raises ``ZeroDivisionError`` for a literal ``x / 0.0`` where JS would
silently produce ``inf``/``nan`` and keep going -- this module does **not**
add a defensive ``or 1`` to these spots (that would be an unfaithful
deviation from the TS), so e.g. a caller feeding a stat set with
``team_total_off_fta == 0`` -- including the degenerate empty-``{}`` stat
set, which (matching TS ``!statSet`` truthiness: ``{}`` is truthy in JS)
does NOT short-circuit and instead falls through into landmine 1 -- will
see an exception where the JS original degrades to NaN propagation (for the
``{}`` case the upstream NaN is contained to the ``teamProbFtHitOnePlus``
diagnostic; every downstream use is behind a ``Team_FTA > 0`` guard). None
of this task's oracle fixtures exercise these edge cases.

**Contrast: ``build_d_rtg`` (``buildDRtg``) is fully guard-ternary'd.** Every
division inside ``buildDRtg`` (``RatingUtils.ts:1252-1485``) is written
``x > 0 ? a / b : 0`` -- there is no TS source line to preserve as a
landmine, and an empty-``{}`` ``stat_set`` computes cleanly (all guards
degrade to ``0``/the ``avg_efficiency`` fallback) rather than raising. This
is a genuine, confirmed-by-reading contrast with :func:`build_o_rtg`, not an
oversight in this port.

**Deferred beyond this task (no owning task in ``PLAN-phase2.md``):**

- ``adjustDefRatingStats`` (``RatingUtils.ts:1488-1522``) -- the DRtg analog
  of :func:`adjust_off_rating_stats`. **No jest test exercises it**
  (``RatingUtils.test.ts`` has no ``adjustDefRatingStats`` test/snapshot, and
  it is absent from the snapshot inventory), so there is no oracle to
  validate a port against. A future task can add it as a direct structural
  analog of :func:`adjust_off_rating_stats` + :func:`build_d_rtg`'s
  ``Off_SOS > 0`` guard once a caller (e.g. Phase 3 RAPM/lineup aggregation)
  needs it -- at which point a synthetic hand-computed test (the same
  strategy used for :func:`build_productivity`) should accompany it.
- The on-ball-defense adjustment family --
  ``injectUncatOnBallDefenseStats`` (``RatingUtils.ts:1527``),
  ``buildOnBallDefenseAdjustmentsPhase1`` (``RatingUtils.ts:1590``), and
  ``injectOnBallDefenseAdjustmentsPhase2`` (further in the file) -- each has
  a ``rating_utils_snap.json`` entry (jest-covered) but no task in
  ``PLAN-phase2.md`` claims them; this task's scope (per its brief and the
  orchestrating prompt) is ``build_d_rtg`` + finalizing
  ``build_productivity``/override surfaces + ``build_net_points`` +
  ``adjust_off_rating_stats`` (the helpers ``buildDRtg`` itself needs plus
  the jest-covered override/correction-factor paths). The on-ball-defense
  family is a separate, proprietary-data-model-dependent (Synergy-style
  on-ball tracking) surface that consumes ``OnBallDefenseModel`` inputs this
  port has no producer for yet -- flagged for a follow-up task rather than
  silently dropped. Every one of these 3 snapshot entries remains
  unconsumed by ``tests/mbb/test_mbb_ratings.py`` as of this task; see that
  module's docstring for the same accounting.
- ``build_off_overrides`` promotion: **kept private.** Grepped
  ``RatingUtils.buildOffOverrides`` across ``src/`` (excluding
  ``RatingUtils.ts`` itself and the test file) -- the only hit is a
  *comment* in ``OverrideUtils.ts:389`` ("There's some weirdness with
  RatingUtils.buildOffOverrides...") noting a design tension, not an actual
  call. ``buildOffOverrides`` is therefore not a public API consumed outside
  ``RatingUtils.ts`` in the upstream source, so per this task's promotion
  rule it stays ``_build_off_overrides`` (private). Contrast with
  ``buildNetPoints`` (called from ``buildLeaderboards.ts``,
  ``PlayerImpactBreakdownTable.tsx``, ``ImpactBreakdownUtils.ts``) and
  ``adjustOffRatingStats``/``adjustDefRatingStats`` (called from
  ``LineupTableUtils.ts``) -- both are genuinely public upstream, which is
  why both are ported as public functions in this task.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, Literal, NamedTuple

from sportsdataverse._common.possessions import COLLEGE_FT_POSSESSION_WEIGHT
from sportsdataverse.mbb._offensive_shooting import (
    _SHOT_BONUS,
    _ShootingStats,
    _AssistCredit,
    _assist_credit,
    _shooting_stats,
)
from sportsdataverse.mbb.mbb_lineup_stats import LineupStatSet, _field_val, _num

__all__ = [
    "ORtgDiagnostics",
    "DRtgDiagnostics",
    "NetPoints",
    "REPLACEMENT_LEVEL",
    "RETAIN_POSS_WITH_REBOUND_RATE",
    "build_productivity",
    "build_o_rtg",
    "build_d_rtg",
    "build_net_points",
    "adjust_off_rating_stats",
]

#: ``ORtgDiagnostics`` (``RatingUtils.ts:12-131``) -- kept as a plain dict
#: alias (field names verbatim from TS, see module docstring).
ORtgDiagnostics = dict[str, Any]

#: ``DRtgDiagnostics`` (``RatingUtils.ts:186-245``) -- same convention as
#: :data:`ORtgDiagnostics` (TS-verbatim keys, plain dict alias).
DRtgDiagnostics = dict[str, Any]

#: ``NetPoints`` (``RatingUtils.ts:133-157``) -- ``build_net_points``'s
#: return shape; TS-verbatim keys.
NetPoints = dict[str, float]

#: The % of average efficiency that represents replacement level.
#: Verbatim from ``RatingUtils.ts:321`` (``RatingUtils.Replacement_Level``).
REPLACEMENT_LEVEL: float = 0.92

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


def _override_diff(field: dict[str, float | None] | None) -> float:
    """Port of ``OverrideUtils.diff`` (``OverrideUtils.ts:460-462``): the
    delta from the raw value to a manual override, or ``0.0`` when the
    field carries no ``old_value`` (``_.isNil(val?.old_value)``).
    """
    if not isinstance(field, dict):
        return 0.0
    old_value = field.get("old_value")
    if old_value is None:
        return 0.0
    val = field.get("value")
    return (val if val else 0.0) - old_value


def _nullish(field: Any, attr: str, default: float) -> float:
    """Port of JS ``field?.[attr] ?? default`` -- the nullish-coalescing
    sibling of :func:`_field_val`'s falsy-coalescing (``field?.[attr] ||
    default``). Used where the TS deliberately uses ``??`` so that an
    explicit ``0`` value is NOT treated as absent (e.g.
    :func:`build_net_points`'s RAPM-delta defaults, ``RatingUtils.ts:1049,
    1119-1120, 1143``) -- ``_field_val`` would incorrectly substitute
    ``default`` for a genuine ``{"value": 0}``.
    """
    if not isinstance(field, dict):
        return default
    val = field.get(attr)
    return val if val is not None else default


def _build_off_overrides(stat_set: LineupStatSet) -> dict[str, dict[str, float]]:
    """Private port of ``RatingUtils.buildOffOverrides`` (``RatingUtils.ts:329-393``).

    Builds the raw-field overrides implied by a player's manual shooting/TO%
    overrides (``off_3p``/``off_2p``/``off_ft``/``off_to`` ``value`` vs.
    ``old_value``), projected onto the fields :func:`build_o_rtg` reads via
    its internal ``stat_get`` when ``override_adjusted=True``. See the
    module docstring for why this stays private for this task.

    Args:
        stat_set: The player's ``LineupStatSet`` (ES-aggregation-shaped
            per-player doc).

    Returns:
        A dict of 11 ``{"value": float}`` overrides:
        ``total_off_fgm``/``total_off_2p_made``/``total_off_3p_made``/
        ``total_off_ftm``/``total_off_to``/``off_poss``/
        ``team_total_off_pts``/``team_total_off_fgm``/
        ``team_total_off_3p_made``/``team_total_off_ftm``/
        ``team_total_off_to``.
    """
    three_p_tries = _num(stat_set, "total_off_3p_attempts", 0.0)
    two_p_tries = _num(stat_set, "total_off_2p_attempts", 0.0)
    free_throw_tries = _num(stat_set, "total_off_fta", 0.0)

    extra_3p_makes = _override_diff(stat_set.get("off_3p")) * three_p_tries
    extra_2p_makes = _override_diff(stat_set.get("off_2p")) * two_p_tries
    extra_fg_makes = extra_3p_makes + extra_2p_makes
    extra_ft_makes = _override_diff(stat_set.get("off_ft")) * free_throw_tries

    # TOs are more complicated -- see RatingUtils.ts:339-347 for the algebra:
    # (old_tos + tos_diff) / (currPoss + tos_diff) = new_to% =>
    # tos_diff = (new_to% * currPoss - old_tos) / (1 - new_to%)
    new_to_pct = _num(stat_set, "off_to", 0.0)
    adj_new_to_pct = 0.9 if new_to_pct > 0.9 else new_to_pct  # avoid stupidly high TO%
    old_tos = _num(stat_set, "total_off_to", 0.0)
    curr_poss = _num(stat_set, "off_poss", 0.0)
    extra_tos = (adj_new_to_pct * curr_poss - old_tos) / (1 - adj_new_to_pct)

    return {
        "total_off_fgm": {"value": _num(stat_set, "total_off_fgm", 0.0) + extra_fg_makes},
        "total_off_2p_made": {"value": _num(stat_set, "total_off_2p_made", 0.0) + extra_2p_makes},
        "total_off_3p_made": {"value": _num(stat_set, "total_off_3p_made", 0.0) + extra_3p_makes},
        "total_off_ftm": {"value": _num(stat_set, "total_off_ftm", 0.0) + extra_ft_makes},
        "total_off_to": {"value": _num(stat_set, "total_off_to", 0.0) + extra_tos},
        "off_poss": {"value": _num(stat_set, "off_poss", 0.0) + extra_tos},
        "team_total_off_pts": {
            "value": (
                _num(stat_set, "team_total_off_pts", 0.0) + 3 * extra_3p_makes + 2 * extra_2p_makes + extra_ft_makes
            )
        },
        "team_total_off_fgm": {"value": _num(stat_set, "team_total_off_fgm", 0.0) + extra_fg_makes},
        "team_total_off_3p_made": {"value": _num(stat_set, "team_total_off_3p_made", 0.0) + extra_3p_makes},
        "team_total_off_ftm": {"value": _num(stat_set, "team_total_off_ftm", 0.0) + extra_ft_makes},
        "team_total_off_to": {"value": _num(stat_set, "team_total_off_to", 0.0) + extra_tos},
    }


def build_productivity(
    o_rtg: float,
    o_adj: float,
    usage: float,
    avg_efficiency: float,
) -> dict[str, float]:
    """Public port of ``RatingUtils.buildProductivity`` (``RatingUtils.ts:963-990``).

    Promoted to public -- see the module docstring's "Ported
    behavior" section for the promotion rationale (RAPM needs to
    import this across module boundaries).

    Converts ``ORtg`` and a few other numbers into "productivity" using Dean
    Oliver's PUE ("Player Usage Efficiency") formulation, SoS-adjusted via
    ``o_adj = avgEfficiency / Def_SOS``. **RAPM prior source:**
    ``Adj_ORtgPlus`` is the value RAPM uses as an individual-offense prior.

    Args:
        o_rtg: The player's (possibly override-adjusted) ``ORtg``.
        o_adj: ``avg_efficiency / Def_SOS`` -- the strength-of-schedule
            adjustment factor.
        usage: ``100 * TotPoss / (Team_Poss or 1)`` -- the player's
            possession-usage percentage.
        avg_efficiency: The league/context average efficiency (``100`` in
            every vendored jest call).

    Returns:
        ``{"Adj_ORtg": float, "Adj_ORtgPlus": float, "Usage_Bonus": float,
        "SoS_Bonus": float}`` -- keys kept TS-verbatim (see module
        docstring's naming-convention note).
    """
    adj_o_rtg = o_rtg * o_adj
    unadjusted_productivity = 0.01 * usage * (o_rtg - avg_efficiency)
    raw_productivity = (
        0.01 * usage * (o_rtg - REPLACEMENT_LEVEL * avg_efficiency) - 0.2 * (1 - REPLACEMENT_LEVEL) * avg_efficiency
    )
    # Adjusted for both SoS and usage:
    adj_o_rtg_plus = (
        0.01 * usage * (adj_o_rtg - REPLACEMENT_LEVEL * avg_efficiency) - 0.2 * (1 - REPLACEMENT_LEVEL) * avg_efficiency
    )

    usage_bonus = 5 * (raw_productivity - unadjusted_productivity)
    sos_bonus = adj_o_rtg_plus - raw_productivity
    return {
        "Adj_ORtg": adj_o_rtg,
        "Adj_ORtgPlus": adj_o_rtg_plus,
        "Usage_Bonus": usage_bonus,
        "SoS_Bonus": sos_bonus,
    }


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

    # NOTE: unguarded division (matches upstream) -- see module docstring.
    team_prob_hit_1plus_ft = 1 - (1 - team_ftm / team_fta) ** 2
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


def _offensive_stat_reader(stat_set: LineupStatSet, override_adjusted: bool) -> Callable[[str], float]:
    """Resolve the optional override projection once, leaving the raw lineup intact."""
    overrides: dict[str, dict[str, float]] = _build_off_overrides(stat_set) if override_adjusted else {}

    def stat_get(key: str) -> float:
        """Port of the ``buildORtg``-local ``statGet`` closure
        (``RatingUtils.ts:423-429``): prefer the override projection, fall
        back to the raw stat-set field, then ``|| 0``.
        """
        override_field = overrides.get(key)
        if override_field is not None:
            raw = override_field.get("value")
        else:
            field = stat_set.get(key)
            raw = field.get("value") if isinstance(field, dict) else None
        return raw if raw else 0.0

    return stat_get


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
        team_fta=_num(stat_set, "team_total_off_fta", 0.0),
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


def _offensive_diagnostics(
    stat_set: LineupStatSet,
    box: _OffensiveBox,
    shooting: _ShootingStats,
    assists: _AssistProduction,
    poss: _OffensivePossessions,
    points: _PointsProduced,
) -> ORtgDiagnostics:
    return {
        # Basic player numbers:
        "rawFga": box.fga,
        "rawFgx": box.fga - box.fgm,
        "rawFgm": box.fgm,
        "ptsFgm": assists.pts_from_fg,
        "rawFtm": box.ftm,
        "rawAssist": box.ast,
        "rawAssistInfo": [f"{v:.0f}" for v in reversed(shooting.assists_totals)],  # (3p first)
        "rawPts": assists.pts_from_fg + box.ftm,
        "rawOrb": box.orb,
        "rawTo": box.tov,
        # Shooting breakdowns, just for display:
        "raw3Fga": _num(stat_set, "total_off_3p_attempts", 0.0),
        "raw2midFga": _num(stat_set, "total_off_2pmid_attempts", 0.0),
        "raw2rimFga": _num(stat_set, "total_off_2prim_attempts", 0.0),
        "raw3Fgm": box.fg3pm,
        "raw2midFgm": _num(stat_set, "total_off_2pmid_made", 0.0),
        "raw2rimFgm": _num(stat_set, "total_off_2prim_made", 0.0),
        # Basic team numbers:
        "teamOrb": box.team_orb,
        "teamPts": box.team_pts,
        "teamFga": box.team_fga,
        "teamFgm": box.team_fgm,
        "teamFta": box.team_fta,
        "teamFtPct": box.team_ftm / box.team_fta if box.team_fta > 0 else 0.0,
        "teamOrbPct": poss.rebounds.team_orb_pct,
        "teamTo": box.team_tov,
        "teamPoss": box.team_poss,
        # 1] Points produced calcs:
        "eFG": assists.e_fg,
        "teamPtsPerScore": points.team_pts_per_score,
        "teamFtHitOnePlus": points.team_fts_hit_1plus,
        "teamProbFtHitOnePlus": poss.free_throws.team_hit_one_plus,
        "rosterOrb": box.roster_orb,
        "teamOrbCreditToRebounder": poss.rebounds.credit_to_rebounder,
        "teamOrbCreditToScorer": poss.rebounds.credit_to_scorer,
        "teamScoreFromReboundPct": poss.rebounds.team_score_rebound_pct,
        "teamOrbWeight": poss.rebounds.team_orb_weight,
        "othersAssist": assists.others_ast,
        "otherEfg": points.other_efg,
        "otherEfgInfo": [f"{100 * v:.1f}" for v in reversed(assists.credit.capped_efg_by_shot_type)],  # (3p first)
        "otherPtsPerFgm": points.other_pts_per_fgm,
        "teamOrbContribPct": poss.rebounds.team_orb_contrib,
        "teamScoredPlayPct": poss.rebounds.team_play_pct,
        # Old school vs new assist%:
        "teamAssistRate_Classic": assists.q_ast_classic,
        "ppFgTeamAstPct_Classic": assists.team_assist_contrib_classic,
        "teamAssistRate": assists.q_ast,
        "ppFgTeamAstPct": assists.credit.team_assist_contrib,
        "teamAssistedEfg": assists.credit.team_assisted_efg,
        # Pts produced:
        "ptsProd": points.pprod,
        "ppOrb": points.pprod_orb_part,
        "ppAssist": points.shots.pprod_ast_part,
        "ppAssist_Classic": points.pprod_ast_part_classic,
        "ppFg": points.shots.pprod_fg_part,
        # 2] Possession Calcs:
        "ftPoss": poss.free_throws.attempts_to_possessions * box.fta,
        "actualFtaToPoss": poss.free_throws.attempts_to_possessions,
        "ftPct": box.ftm / box.fta if box.fta > 0 else 0.0,
        "missedBothFTs": poss.free_throws.miss_both,
        "offPlaysLessPoss": box.fga + box.fta * poss.free_throws.attempts_to_possessions + box.tov - box.off_poss,
        "offPoss": box.off_poss,
        "fgPart": assists.credit.fg_part,
        "ftPart": poss.free_throws.scoring_possessions,
        "astPart": sum(assists.credit.ast_part),
        "astPart_Classic": assists.ast_part_classic,
        "orbPart": poss.orb_part,
        "teamScoringPoss": poss.free_throws.team_scoring_possessions,
        "teamPlays": poss.rebounds.num_team_plays,
        "adjPoss": poss.tot_poss,
        "scoringPoss": poss.sc_poss,
        "fgxPoss": poss.fgx_poss,
        "ftxPoss": poss.ftx_poss,
    }


def _net_point_inputs(shots: _ShotProduction) -> ORtgDiagnostics:
    return {
        # Some decomposition for Net Points calcs:
        "rimPoss": shots.rim_poss,
        "midPoss": shots.mid_poss,
        "threePoss": shots.three_poss,
        "astThreePoss": shots.ast_three_poss,
        "astTwoPoss": shots.ast_two_poss,
        "rimPtsProd": shots.rim_pts_prod,
        "midPtsProd": shots.mid_pts_prod,
        "threePtsProd": shots.three_pts_prod,
        "astThreePProd": shots.ast_three_pprod,
        "astTwoPProd": shots.ast_two_pprod,
        # Adjustment for pts/possession discrepancies (set by callers, default identity):
        "adjPtsFactor": 1,
        "adjPossFactor": 1,
    }


def build_o_rtg(
    stat_set: LineupStatSet | None,
    roster_stats_by_code: dict[str, LineupStatSet] | None,
    extra_team_stat_info: LineupStatSet,
    avg_efficiency: float,
    calc_diags: bool,
    override_adjusted: bool,
) -> tuple[
    dict[str, float] | None,
    dict[str, float] | None,
    dict[str, float] | None,
    dict[str, float] | None,
    ORtgDiagnostics | None,
]:
    """Individual offensive rating (Dean-Oliver ORtg) + diagnostics.

    Faithful port of ``RatingUtils.buildORtg`` (``RatingUtils.ts:398-960``).
    See the module docstring for the signature-vs-brief note (this mirrors
    the TS 6-positional-arg / 5-tuple contract verbatim, snake_cased) and
    the diagnostics-dict key-naming convention (TS-verbatim, not
    snake_cased).

    Args:
        stat_set: The player's ``LineupStatSet`` (ES-aggregation-shaped
            per-player doc, "IndivStatSet" upstream). ``None`` returns an
            all-``None`` 5-tuple (``RatingUtils.ts:412-413``'s
            ``if (!statSet)`` -- null/undefined only). An **empty dict does
            NOT short-circuit** (``{}`` is truthy in JS and falls through to
            compute upstream); in this port it falls into unguarded-division
            landmine 1 and raises ``ZeroDivisionError`` where the TS
            degrades to a NaN-laced degenerate result -- see the module
            docstring's landmine list.
        roster_stats_by_code: ``{player_code: LineupStatSet}`` for every
            player on the roster -- used for the approximate team-ORB
            apportionment and the per-shot-location assisted-eFG fallback.
            ``None`` is treated as ``{}`` (every vendored jest call passes
            a literal ``{}``).
        extra_team_stat_info: ``{"total_off_to": {...}, "sum_total_off_to":
            {...}}`` -- team-level TOV bookkeeping used to compute
            "unblamed" team turnovers apportioned by ``off_team_poss_pct``.
        avg_efficiency: League/context average efficiency (``100`` in every
            vendored jest call).
        calc_diags: When ``True``, populate the 5th tuple slot
            (``ORtgDiagnostics``); otherwise it is ``None``.
        override_adjusted: When ``True``, apply :func:`_build_off_overrides`
            to the raw made/attempt/turnover fields before computing, and
            additionally recurse once (with ``calc_diags=False,
            override_adjusted=False``) to compute the un-overridden "raw"
            values for the 3rd/4th tuple slots.

    Returns:
        A 5-tuple ``(o_rtg, adj_o_rtg, raw_o_rtg, raw_adj_o_rtg,
        o_rtg_diags)``:

        - ``o_rtg``: ``{"value": ORtg}`` when ``TotPoss > 0``, else ``None``.
        - ``adj_o_rtg``: ``{"value": Adj_ORtgPlus}`` when ``TotPoss > 0``,
          else ``None``.
        - ``raw_o_rtg``: when ``calc_diags or override_adjusted``, the
          un-overridden ``ORtg`` (``None`` if ``override_adjusted=False``,
          since no un-overridden pass was computed); otherwise a special
          internal-recursion value ``{"value": usage}``
          (``RatingUtils.ts:835``'s "if called internally return usage
          here" case).
        - ``raw_adj_o_rtg``: the un-overridden ``adj_o_rtg`` (``None`` when
          ``override_adjusted=False``).
        - ``o_rtg_diags``: the full ``ORtgDiagnostics`` dict (``None``
          unless ``calc_diags=True``).

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_ratings import build_o_rtg

            o_rtg, adj_o_rtg, _, _, diags = build_o_rtg(
                player, {}, {"total_off_to": {"value": 0}, "sum_total_off_to": {}},
                100.0, True, False,
            )
            print(o_rtg["value"], diags["oRtg"])

        Override-adjusted (manual shooting-% overrides applied)::

            o_rtg2, adj_o_rtg2, raw_o_rtg2, raw_adj_o_rtg2, _ = build_o_rtg(
                player, {}, {"total_off_to": {"value": 0}, "sum_total_off_to": {}},
                100.0, False, True,
            )

    See Also:
        * `hoopR`_ -- R-side college basketball data + on/off analysis.
        * `wehoop`_ -- women's college basketball counterpart.

    .. _hoopR: https://hoopR.sportsdataverse.org
    .. _wehoop: https://wehoop.sportsdataverse.org
    """
    # TS `if (!statSet)` (RatingUtils.ts:412) -- only null/undefined are
    # falsy for an object-typed arg; `{}` is truthy in JS and falls through:
    if stat_set is None:
        return (None, None, None, None, None)

    roster = roster_stats_by_code or {}

    stat_get = _offensive_stat_reader(stat_set, override_adjusted)
    box = _offensive_box(stat_set, roster, extra_team_stat_info, stat_get, avg_efficiency)
    shooting = _shooting_stats(stat_set, stat_get)
    assists = _assist_production(box, shooting, roster)
    poss = _offensive_possessions(box, assists)
    points = _points_produced(box, shooting, assists, poss)

    o_rtg = 100 * (points.pprod / poss.tot_poss) if poss.tot_poss > 0 else 0.0

    # Calculate actual ORtg usage and use that in all ORtg calcs:
    usage = (100 * poss.tot_poss) / (box.team_poss or 1.0)

    o_adj = avg_efficiency / box.def_sos
    # (not used any more, kept for display parity)
    sd_at_usage = usage * -0.144 + 13.023
    sds_above_mean = (o_rtg - avg_efficiency) / sd_at_usage if sd_at_usage > 0 else 0.0
    sd_at_usage_20 = 10.143
    regressed_o_rtg = avg_efficiency + sds_above_mean * sd_at_usage_20

    productivity = build_productivity(o_rtg, o_adj, usage, avg_efficiency)
    adj_o_rtg = productivity["Adj_ORtg"]
    adj_o_rtg_plus = productivity["Adj_ORtgPlus"]
    usage_bonus = productivity["Usage_Bonus"]
    sos_bonus = productivity["SoS_Bonus"]

    # If the values have been overridden, also calculate the un-overridden values:
    raw_o_rtg: dict[str, float] | None
    raw_adj_rating: dict[str, float] | None
    raw_usage: dict[str, float] | None
    if override_adjusted:
        raw_result = build_o_rtg(stat_set, roster_stats_by_code, extra_team_stat_info, avg_efficiency, False, False)
        raw_o_rtg, raw_adj_rating, raw_usage = raw_result[0], raw_result[1], raw_result[2]
    else:
        raw_o_rtg = raw_adj_rating = raw_usage = None

    diags: ORtgDiagnostics | None = None
    if calc_diags:
        raw_usage_val = None if raw_usage is None else max(raw_usage["value"], 0.0)
        diags = {
            **_offensive_diagnostics(stat_set, box, shooting, assists, poss, points),
            # Adjusted calcs:
            "oRtg": o_rtg,
            "oRtg_Classic": points.o_rtg_classic,
            "defSos": box.def_sos,
            "avgEff": avg_efficiency,
            "SD_at_Usage": sd_at_usage,  # (these 4 aren't used any more but kept for info)
            "SDs_Above_Mean": sds_above_mean,
            "SD_at_Usage_20": sd_at_usage_20,
            "Regressed_ORtg": regressed_o_rtg,
            "Usage": max(usage, 0.0),  # (sane in edge cases; can replace off_usage)
            "Raw_Usage": raw_usage_val,
            "Usage_Bonus": usage_bonus,
            "SoS_Bonus": sos_bonus,
            "adjORtg": adj_o_rtg,
            "adjORtgPlus": adj_o_rtg_plus,
            **_net_point_inputs(points.shots),
        }

    return (
        {"value": o_rtg} if poss.tot_poss > 0 else None,
        {"value": adj_o_rtg_plus} if poss.tot_poss > 0 else None,
        raw_o_rtg if (calc_diags or override_adjusted) else {"value": usage},
        raw_adj_rating,
        diags,
    )


def _build_def_overrides(stat_set: LineupStatSet) -> dict[str, dict[str, float]]:
    """Private port of ``RatingUtils.buildDefOverrides`` (``RatingUtils.ts:1237-1249``).

    ``build_d_rtg``'s own override source -- separate from
    :func:`_build_off_overrides` (see the module docstring). Projects the
    manual 3P-defense-percentage override (``oppo_def_3p`` ``value`` vs.
    ``old_value``) onto the two raw fields :func:`build_d_rtg` reads via its
    internal ``stat_get`` when ``override_adjusted=True``.

    Args:
        stat_set: The player's stat dict (``Record<string, any>`` upstream,
            not the narrower ``IndivStatSet`` -- ``buildDRtg`` itself is
            loosely typed in the TS source).

    Returns:
        ``{"oppo_total_def_pts": {"value": float}, "oppo_total_def_fgm":
        {"value": float}}``.
    """
    three_p_tries = _num(stat_set, "oppo_total_def_3p_attempts", 0.0)
    extra_3p_makes = _override_diff(stat_set.get("oppo_def_3p")) * three_p_tries
    return {
        "oppo_total_def_pts": {"value": _num(stat_set, "oppo_total_def_pts", 0.0) + 3 * extra_3p_makes},
        "oppo_total_def_fgm": {"value": _num(stat_set, "oppo_total_def_fgm", 0.0) + extra_3p_makes},
    }


class _DefensiveBox(NamedTuple):
    stl: float
    blk: float
    drb: float
    pf: float
    team_drb: float
    team_blk: float
    team_stl: float
    team_pf: float
    opponent_fga: float
    opponent_fgm: float
    opponent_orb: float
    opponent_tov: float
    opponent_fta: float
    opponent_ftm: float
    opponent_possessions_pbp: float
    opponent_ft_poss: float
    opponent_possessions_box: float
    opponent_pts: float


def _defensive_box(stat_set: LineupStatSet, override_adjusted: bool) -> _DefensiveBox:
    overrides: dict[str, dict[str, float]] = _build_def_overrides(stat_set) if override_adjusted else {}

    def stat_get(key: str) -> float:
        """Port of the ``buildDRtg``-local ``statGet`` closure
        (``RatingUtils.ts:1270-1274``): prefer the override projection,
        fall back to the raw stat-set field, then ``|| 0``.
        """
        override_field = overrides.get(key)
        if override_field is not None:
            raw = override_field.get("value")
        else:
            field = stat_set.get(key)
            raw = field.get("value") if isinstance(field, dict) else None
        return raw if raw else 0.0

    opponent_fga = _num(stat_set, "oppo_total_def_fga", 0.0)
    opponent_orb = _num(stat_set, "oppo_total_def_orb", 0.0)
    opponent_tov = _num(stat_set, "oppo_total_def_to", 0.0)
    opponent_fta = _num(stat_set, "oppo_total_def_fta", 0.0)
    opponent_ft_poss = COLLEGE_FT_POSSESSION_WEIGHT * opponent_fta

    return _DefensiveBox(
        stl=_num(stat_set, "total_off_stl", 0.0),
        blk=_num(stat_set, "total_off_blk", 0.0),
        drb=_num(stat_set, "total_off_drb", 0.0),
        pf=_num(stat_set, "total_off_foul", 0.0),
        team_drb=_num(stat_set, "team_total_off_drb", 0.0),
        team_blk=_num(stat_set, "team_total_off_blk", 0.0),
        team_stl=_num(stat_set, "team_total_off_stl", 0.0),
        team_pf=_num(stat_set, "team_total_off_foul", 0.0),
        opponent_fga=opponent_fga,
        opponent_fgm=stat_get("oppo_total_def_fgm"),
        opponent_orb=opponent_orb,
        opponent_tov=opponent_tov,
        opponent_fta=opponent_fta,
        opponent_ftm=_num(stat_set, "oppo_total_def_ftm", 0.0),
        opponent_possessions_pbp=_num(stat_set, "oppo_total_def_poss", 0.0),
        opponent_ft_poss=opponent_ft_poss,
        opponent_possessions_box=opponent_ft_poss + opponent_fga + opponent_tov - opponent_orb,
        opponent_pts=stat_get("oppo_total_def_pts"),
    )


class _StopCredit(NamedTuple):
    dfg_pct: float
    team_dor_pct: float
    credit_to_shot_defense: float
    credit_to_rebounder: float
    fm_wt: float
    team_miss_weight: float
    pf_pct: float
    opponent_miss_all_fts: float
    no_shot_credit: float
    rebound_credit: float
    ft_miss_credit: float
    stops_ind: float
    opponent_fg_miss: float
    opponent_non_stl_tov: float
    stops_team: float
    stops: float


def _stop_credit(box: _DefensiveBox) -> _StopCredit:
    dfg_pct = box.opponent_fgm / box.opponent_fga if box.opponent_fga > 0 else 0.0
    total_rbs = box.opponent_orb + box.team_drb
    team_dor_pct = box.opponent_orb / total_rbs if total_rbs > 0 else 0.0
    credit_to_shot_defense = dfg_pct * (1 - team_dor_pct)
    credit_to_rebounder = (1 - dfg_pct) * team_dor_pct
    fm_wt = (
        credit_to_shot_defense / (credit_to_shot_defense + credit_to_rebounder)
        if (credit_to_shot_defense + credit_to_rebounder) > 0
        else 0.0
    )

    team_miss_weight = fm_wt * (1 - RETAIN_POSS_WITH_REBOUND_RATE * team_dor_pct)
    pf_pct = box.pf / box.team_pf if box.team_pf > 0 else 0.0
    opponent_miss_all_fts = (1 - box.opponent_ftm / box.opponent_fta) ** 2 if box.opponent_fta > 0 else 0.0
    no_shot_credit = box.stl + box.blk * team_miss_weight
    rebound_credit = box.drb * (1 - fm_wt)
    ft_miss_credit = pf_pct * box.opponent_ft_poss * opponent_miss_all_fts
    stops_ind = no_shot_credit + rebound_credit + ft_miss_credit

    opponent_fg_miss = box.opponent_fga - box.opponent_fgm - box.team_blk
    opponent_non_stl_tov = box.opponent_tov - box.team_stl
    stops_team = 0.2 * (opponent_fg_miss * team_miss_weight + opponent_non_stl_tov)

    stops = stops_ind + stops_team
    return _StopCredit(
        dfg_pct=dfg_pct,
        team_dor_pct=team_dor_pct,
        credit_to_shot_defense=credit_to_shot_defense,
        credit_to_rebounder=credit_to_rebounder,
        fm_wt=fm_wt,
        team_miss_weight=team_miss_weight,
        pf_pct=pf_pct,
        opponent_miss_all_fts=opponent_miss_all_fts,
        no_shot_credit=no_shot_credit,
        rebound_credit=rebound_credit,
        ft_miss_credit=ft_miss_credit,
        stops_ind=stops_ind,
        opponent_fg_miss=opponent_fg_miss,
        opponent_non_stl_tov=opponent_non_stl_tov,
        stops_team=stops_team,
        stops=stops,
    )


def _stop_rate(stops: float, possessions: float) -> float:
    return stops / (0.2 * possessions) if possessions > 0 else 0.0


def _defensive_ratings(
    box: _DefensiveBox, credit: _StopCredit, avg_efficiency: float, off_sos: float, calc_diags: bool
) -> tuple[float, float, DRtgDiagnostics | None]:
    stop_pct = _stop_rate(credit.stops, box.opponent_possessions_box)
    stop_pct_no_blks = _stop_rate(credit.stops - box.blk * credit.team_miss_weight, box.opponent_possessions_box)
    stop_pct_no_stls = _stop_rate(credit.stops - box.stl, box.opponent_possessions_box)
    stop_pct_no_rebs = _stop_rate(credit.stops - credit.rebound_credit, box.opponent_possessions_box)
    opponent_hit_fts = 1 - credit.opponent_miss_all_fts
    team_drtg_pbp = 100 * (box.opponent_pts / box.opponent_possessions_pbp) if box.opponent_possessions_pbp > 0 else 0.0
    team_drtg_box = 100 * (box.opponent_pts / box.opponent_possessions_box) if box.opponent_possessions_box > 0 else 0.0

    sc_poss = box.opponent_fgm + opponent_hit_fts * box.opponent_ft_poss
    d_pts_per_sc_poss = box.opponent_pts / sc_poss if sc_poss > 0 else 0.0

    player_drtg = 100 * d_pts_per_sc_poss * (1 - stop_pct)
    blk_bonus = player_drtg - 100 * d_pts_per_sc_poss * (1 - stop_pct_no_blks)
    stl_bonus = player_drtg - 100 * d_pts_per_sc_poss * (1 - stop_pct_no_stls)
    drb_bonus = player_drtg - 100 * d_pts_per_sc_poss * (1 - stop_pct_no_rebs)
    player_delta = 0.2 * (player_drtg - team_drtg_box)

    d_rtg = team_drtg_pbp + player_delta
    adj_d_rtg = d_rtg * (avg_efficiency / off_sos) if off_sos > 0 else 0.0
    adj_d_rtg_plus = 0.2 * (adj_d_rtg - avg_efficiency)
    diags: DRtgDiagnostics | None = None
    if calc_diags:
        diags = {
            "stl": box.stl,
            "blk": box.blk,
            "drb": box.drb,
            "pfPct": credit.pf_pct,
            "playerRtg": player_drtg,
            "playerDelta": player_delta,
            "scPossConceded": 1 - stop_pct,
            "noShotCredit": credit.no_shot_credit,
            "reboundCredit": credit.rebound_credit,
            "missFtCredit": credit.ft_miss_credit,
            "stopsIndPct": _stop_rate(credit.stops_ind, box.opponent_possessions_box),
            "stopsTeamPct": _stop_rate(credit.stops_team, box.opponent_possessions_box),
            "teamBlk": box.team_blk,
            "oppoPts": box.opponent_pts,
            "oppoPoss": box.opponent_possessions_pbp,
            "oppoFga": box.opponent_fga,
            "oppoFgm": box.opponent_fgm,
            "oppoFtm": box.opponent_ftm,
            "oppoFta": box.opponent_fta,
            "oppoFtPoss": box.opponent_ft_poss,
            "oppoTov": box.opponent_tov,
            "teamStl": box.team_stl,
            "teamDrb": box.team_drb,
            "opponentOrbPct": credit.team_dor_pct,
            "opponentFgPct": credit.dfg_pct,
            "teamOrbCreditToDefender": credit.credit_to_shot_defense,
            "teamOrbCreditToRebounder": credit.credit_to_rebounder,
            "teamDvsRebCredit": credit.fm_wt,
            "oppoFgMiss": credit.opponent_fg_miss,
            "oppoNonStlTov": credit.opponent_non_stl_tov,
            "teamMissWeight": credit.team_miss_weight,
            "oppoFtPct": box.opponent_ftm / box.opponent_fta if box.opponent_fta > 0 else 0.0,
            "oppoFtHitOnePlus": opponent_hit_fts * box.opponent_ft_poss,
            "oppoProbFtHitOnePlus": opponent_hit_fts,
            "oppoScPoss": sc_poss,
            "oppoPtsPerScore": d_pts_per_sc_poss,
            "teamRtg": team_drtg_pbp,
            "dRtg": d_rtg,
            "offSos": off_sos,
            "avgEff": avg_efficiency,
            "adjDRtg": adj_d_rtg,
            "adjDRtgPlus": adj_d_rtg_plus,
            "StlBonus": stl_bonus,
            "BlkBonus": blk_bonus,
            "DrbBonus": drb_bonus,
            "adjPossFactor": 1,
            "adjPtsFactor": 1,
        }
    return d_rtg, adj_d_rtg_plus, diags


def build_d_rtg(
    stat_set: LineupStatSet | None,
    avg_efficiency: float,
    calc_diags: bool,
    override_adjusted: bool,
) -> tuple[
    dict[str, float] | None,
    dict[str, float] | None,
    dict[str, float] | None,
    dict[str, float] | None,
    DRtgDiagnostics | None,
]:
    """Individual defensive rating (Dean-Oliver DRtg) + diagnostics.

    Faithful port of ``RatingUtils.buildDRtg`` (``RatingUtils.ts:1252-1485``).
    Mirrors :func:`build_o_rtg`'s structure (``stat_get`` closure,
    ``calc_diags``/``override_adjusted`` flag pair, recursive
    un-overridden raw-value pass) over the simpler
    ``(stat_set, avg_efficiency, calc_diags, override_adjusted)`` 4-arg
    signature (no roster/extra-team-stat args, confirmed against the TS).

    Args:
        stat_set: The player's stat dict. ``None`` returns an all-``None``
            5-tuple (``RatingUtils.ts:1264-1265``'s ``if (!statSet)`` --
            null/undefined only). Unlike :func:`build_o_rtg`, an **empty
            dict computes cleanly** -- every division in ``buildDRtg`` is
            guard-ternary'd (see the module docstring's "Contrast" note),
            so ``{}`` does not raise ``ZeroDivisionError``.
        avg_efficiency: League/context average efficiency (``100`` in every
            vendored jest call).
        calc_diags: When ``True``, populate the 5th tuple slot
            (``DRtgDiagnostics``); otherwise it is ``None``.
        override_adjusted: When ``True``, apply :func:`_build_def_overrides`
            to the raw opponent-FGM/points fields before computing, and
            additionally recurse once (with ``calc_diags=False,
            override_adjusted=False``) to compute the un-overridden "raw"
            values for the 3rd/4th tuple slots.

    Returns:
        A 5-tuple ``(d_rtg, adj_d_rtg, raw_d_rtg, raw_adj_d_rtg,
        d_rtg_diags)``:

        - ``d_rtg``: ``{"value": DRtg}`` when ``Opponent_Possessions_Box >
          0``, else ``None``.
        - ``adj_d_rtg``: ``{"value": Adj_DRtgPlus}`` under the same guard.
        - ``raw_d_rtg`` / ``raw_adj_d_rtg``: the un-overridden values from
          the recursive call when ``override_adjusted=True``; ``None``
          otherwise (unlike :func:`build_o_rtg`, there is no internal-usage
          special case here -- the TS destructures only the first 2 slots
          of the recursive 5-tuple).
        - ``d_rtg_diags``: the full ``DRtgDiagnostics`` dict (``None``
          unless ``calc_diags=True``).

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_ratings import build_d_rtg

            d_rtg, adj_d_rtg, _, _, diags = build_d_rtg(player, 100.0, True, False)
            print(d_rtg["value"], diags["dRtg"])

        Override-adjusted (manual 3P-defense-% override applied)::

            d_rtg2, adj_d_rtg2, raw_d_rtg2, raw_adj_d_rtg2, _ = build_d_rtg(
                player, 100.0, False, True,
            )

    See Also:
        * `hoopR`_ -- R-side college basketball data + on/off analysis.
        * `wehoop`_ -- women's college basketball counterpart.

    .. _hoopR: https://hoopR.sportsdataverse.org
    .. _wehoop: https://wehoop.sportsdataverse.org
    """
    if stat_set is None:
        return (None, None, None, None, None)
    box = _defensive_box(stat_set, override_adjusted)
    credit = _stop_credit(box)
    off_sos = _num(stat_set, "off_adj_opp", avg_efficiency)
    d_rtg, adj_d_rtg_plus, diags = _defensive_ratings(box, credit, avg_efficiency, off_sos, calc_diags)
    raw_d_rtg: dict[str, float] | None
    raw_adj_rating: dict[str, float] | None
    if override_adjusted:
        raw_result = build_d_rtg(stat_set, avg_efficiency, False, False)
        raw_d_rtg, raw_adj_rating = raw_result[0], raw_result[1]
    else:
        raw_d_rtg = raw_adj_rating = None
    return (
        {"value": d_rtg} if box.opponent_possessions_box > 0 else None,
        {"value": adj_d_rtg_plus} if box.opponent_possessions_box > 0 else None,
        raw_d_rtg,
        raw_adj_rating,
        diags,
    )


def _offensive_net_points(
    player_rapm_and_poss_pct: LineupStatSet,
    ortg: ORtgDiagnostics,
    avg_eff: float,
    scale_type: Literal["T%", "P%", "/G"],
    num_games: float = 1,
    missing_game_adjustment: float = 1,
) -> NetPoints:
    avg_ppp = 0.01 * avg_eff

    # Offense:
    off_poss_pct = _nullish(player_rapm_and_poss_pct.get("off_team_poss_pct"), "value", 0.0)
    off_pos_while_on_floor = ortg["teamPoss"]

    if scale_type == "/G":
        off_scale = 1.0 / (num_games or 1)
    elif scale_type == "P%":
        off_scale = 100 / (off_pos_while_on_floor or 1)
    else:
        off_scale = (100 * off_poss_pct * missing_game_adjustment) / (off_pos_while_on_floor or 1)

    off_net_pts_3p = (
        ortg["threePtsProd"] * ortg["adjPtsFactor"] - ortg["threePoss"] * ortg["adjPossFactor"] * avg_ppp
    ) * off_scale
    off_net_pts_mid = (
        ortg["midPtsProd"] * ortg["adjPtsFactor"] - ortg["midPoss"] * ortg["adjPossFactor"] * avg_ppp
    ) * off_scale
    off_net_pts_rim = (
        ortg["rimPtsProd"] * ortg["adjPtsFactor"] - ortg["rimPoss"] * ortg["adjPossFactor"] * avg_ppp
    ) * off_scale
    off_net_pts_orb = (
        ortg["ppOrb"] * ortg["adjPtsFactor"] - ortg["orbPart"] * ortg["adjPossFactor"] * avg_ppp
    ) * off_scale
    adjusted_ft_poss = ortg["ftPart"] * (1 - ortg["teamOrbContribPct"]) + ortg["ftxPoss"]
    off_net_pts_ft = (
        ortg["rawFtm"] * (1 - ortg["teamOrbContribPct"]) * ortg["adjPtsFactor"]
        - adjusted_ft_poss * ortg["adjPossFactor"] * avg_ppp
    ) * off_scale
    off_net_pts_to = -ortg["rawTo"] * ortg["adjPossFactor"] * avg_ppp * off_scale
    off_net_pts_ast2 = (
        ortg["astThreePProd"] * ortg["adjPtsFactor"] - ortg["astThreePoss"] * ortg["adjPossFactor"] * avg_ppp
    ) * off_scale
    off_net_pts_ast3 = (
        ortg["astTwoPProd"] * ortg["adjPtsFactor"] - ortg["astTwoPoss"] * ortg["adjPossFactor"] * avg_ppp
    ) * off_scale

    off_net_pts_volume = ortg["Usage_Bonus"] * 0.2 * ortg["teamPoss"] * 0.01 * off_scale
    off_net_pts_sos = ortg["SoS_Bonus"] * ortg["teamPoss"] * 0.01 * off_scale

    off_adj_rapm = player_rapm_and_poss_pct.get("off_adj_rapm")
    if off_adj_rapm is not None:
        off_delta = _field_val(off_adj_rapm, "value", 0.0) - ortg["adjORtgPlus"]
        off_net_pts_wowy = off_delta * ortg["teamPoss"] * 0.01 * off_scale
    else:
        off_net_pts_wowy = 0.0

    off_net_pts = _nullish(off_adj_rapm, "value", ortg["adjORtgPlus"]) * ortg["teamPoss"] * 0.01 * off_scale

    off_net_pts_derived = (
        off_net_pts_3p
        + off_net_pts_mid
        + off_net_pts_rim
        + off_net_pts_ft
        + off_net_pts_ast2
        + off_net_pts_ast3
        + off_net_pts_to
        + off_net_pts_orb
        + off_net_pts_volume
        + off_net_pts_wowy
        + off_net_pts_sos
    )
    return {
        "offNetPts": off_net_pts,
        "offNetPtsDerived": off_net_pts_derived,
        "offNetPtsAst2": off_net_pts_ast2,
        "offNetPtsAst3": off_net_pts_ast3,
        "offNetPtsOrb": off_net_pts_orb,
        "offNetPtsRim": off_net_pts_rim,
        "offNetPts3P": off_net_pts_3p,
        "offNetPtsMid": off_net_pts_mid,
        "offNetPtsFt": off_net_pts_ft,
        "offNetPtsTo": off_net_pts_to,
        "offNetPtsVolume": off_net_pts_volume,
        "offNetPtsWowy": off_net_pts_wowy,
        "offNetPtsSos": off_net_pts_sos,
    }


def _defensive_net_points(
    player_rapm_and_poss_pct: LineupStatSet,
    drtg: DRtgDiagnostics,
    avg_eff: float,
    scale_type: Literal["T%", "P%", "/G"],
    num_games: float = 1,
    missing_game_adjustment: float = 1,
) -> NetPoints:
    # Defense (note: def net points are +ve == good):
    def_poss_pct = _nullish(player_rapm_and_poss_pct.get("def_team_poss_pct"), "value", 0.0)
    def_pos_while_on_floor = drtg["oppoPoss"]

    if scale_type == "/G":
        def_scale = 1.0 / (num_games or 1)
    elif scale_type == "P%":
        def_scale = 100 / (def_pos_while_on_floor or 1)
    else:
        def_scale = (100 * missing_game_adjustment * def_poss_pct) / (def_pos_while_on_floor or 1)

    on_ball_diags: dict[str, Any] | None = drtg.get("onBallDiags")
    has_on_ball = on_ball_diags is not None
    if on_ball_diags is not None:
        adj_drtg_to_use = on_ball_diags["adjDRtgPlus"]
        on_ball_drtg_delta = drtg["adjDRtgPlus"] - on_ball_diags["adjDRtgPlus"]
        d_rtg_to_use = on_ball_diags["dRtg"]
    else:
        adj_drtg_to_use = drtg["adjDRtgPlus"]
        on_ball_drtg_delta = 0.0
        d_rtg_to_use = drtg["dRtg"]

    def_adj_rapm = player_rapm_and_poss_pct.get("def_adj_rapm")
    if def_adj_rapm is not None:
        def_delta = _field_val(def_adj_rapm, "value", 0.0) - adj_drtg_to_use
        def_net_pts_wowy = -def_delta * drtg["oppoPoss"] * 0.01 * def_scale
    else:
        def_net_pts_wowy = 0.0
    def_net_pts_before_rapm = -adj_drtg_to_use * drtg["oppoPoss"] * 0.01 * def_scale

    unadj_def_net = (avg_eff - d_rtg_to_use) * 0.2 * drtg["oppoPoss"] * 0.01 * def_scale

    def_net_pts_stl = -0.2 * 0.2 * drtg["StlBonus"] * drtg["oppoPoss"] * 0.01 * def_scale
    def_net_pts_blk = -0.2 * 0.2 * drtg["BlkBonus"] * drtg["oppoPoss"] * 0.01 * def_scale
    def_net_pts_reb = -0.2 * 0.2 * drtg["DrbBonus"] * drtg["oppoPoss"] * 0.01 * def_scale

    if on_ball_diags is not None:
        def_net_pts_sos = (on_ball_diags["dRtg"] - on_ball_diags["adjDRtg"]) * 0.2
    else:
        def_net_pts_sos = def_net_pts_before_rapm - unadj_def_net

    def_net_pts_team = (
        def_net_pts_before_rapm
        - def_net_pts_sos
        - def_net_pts_reb
        - def_net_pts_blk
        - def_net_pts_stl
        - on_ball_drtg_delta
    )

    result: NetPoints = {
        "defNetPts": def_net_pts_before_rapm + def_net_pts_wowy,
        "defNetPtsWowy": def_net_pts_wowy,
        "defNetPtsSos": def_net_pts_sos,
        "defNetPtsStl": def_net_pts_stl,
        "defNetPtsBlk": def_net_pts_blk,
        "defNetPtsReb": def_net_pts_reb,
        "defNetPtsTeam": def_net_pts_team,
    }
    if has_on_ball:
        result["defNetPtsIndiv"] = on_ball_drtg_delta
    return result


def build_net_points(
    player_rapm_and_poss_pct: LineupStatSet,
    ortg: ORtgDiagnostics,
    drtg: DRtgDiagnostics,
    avg_eff: float,
    scale_type: Literal["T%", "P%", "/G"],
    num_games: float = 1,
    missing_game_adjustment: float = 1,
) -> NetPoints:
    """Decompose ORtg/DRtg + RAPM into a Net-Points-like breakdown.

    Faithful port of ``RatingUtils.buildNetPoints`` (``RatingUtils.ts:1036-1234``).
    Genuinely public upstream (called from ``buildLeaderboards.ts``,
    ``PlayerImpactBreakdownTable.tsx``, and ``ImpactBreakdownUtils.ts``), so
    this port is public too.

    Args:
        player_rapm_and_poss_pct: The player's stat dict -- reads
            ``off_team_poss_pct``/``def_team_poss_pct`` (nullish-coalesced
            to ``0.0``, see :func:`_nullish`) and, when present,
            ``off_adj_rapm``/``def_adj_rapm`` (each a ``{"value": float}``
            "Statistic"-shaped field) for the RAPM "with-or-without-you"
            (WOWY) deltas.
        ortg: An :data:`ORtgDiagnostics` dict from :func:`build_o_rtg`
            (``calc_diags=True``), typically with ``adjPtsFactor``/
            ``adjPossFactor`` overridden from their ``1`` default by a
            missing-possession correction.
        drtg: A :data:`DRtgDiagnostics` dict from :func:`build_d_rtg`
            (``calc_diags=True``). If it carries an ``onBallDiags`` key
            (this port's :func:`build_d_rtg` never sets one -- see the
            module docstring's deferred-work note), the on-ball-adjusted
            branch is used instead of the base ``dRtg``/``adjDRtgPlus``.
        avg_eff: League/context average efficiency.
        scale_type: ``"T%"`` (scale by on-floor team-possession share,
            ``avgEff``-adjusted possession count), ``"P%"`` (scale to
            100 possessions), or ``"/G"`` (scale to per-game).
        num_games: Divisor for the ``"/G"`` scale type. Default ``1``.
        missing_game_adjustment: Multiplier folded into the ``"T%"`` scale
            factor for imputed-missing-games correction. Default ``1``.

    Returns:
        A :data:`NetPoints` dict -- 20 keys, plus an optional
        ``defNetPtsIndiv`` 21st key present only when ``drtg["onBallDiags"]``
        is set (TS-verbatim key names throughout).

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_ratings import build_o_rtg, build_d_rtg, build_net_points

            _, _, _, _, o_diags = build_o_rtg(player, {}, {}, 100.0, True, False)
            _, _, _, _, d_diags = build_d_rtg(player, 100.0, True, False)
            net_pts = build_net_points(player, o_diags, d_diags, 100.0, "T%")
            print(net_pts["offNetPts"], net_pts["defNetPts"])

    See Also:
        * `hoopR`_ -- R-side college basketball data + on/off analysis.
        * `wehoop`_ -- women's college basketball counterpart.

    .. _hoopR: https://hoopR.sportsdataverse.org
    .. _wehoop: https://wehoop.sportsdataverse.org
    """
    offense = _offensive_net_points(
        player_rapm_and_poss_pct, ortg, avg_eff, scale_type, num_games, missing_game_adjustment
    )
    defense = _defensive_net_points(
        player_rapm_and_poss_pct, drtg, avg_eff, scale_type, num_games, missing_game_adjustment
    )
    return {**offense, **defense}


def adjust_off_rating_stats(
    pts_correction_factor: float,
    poss_correction_factor: float,
    mutable_o_rtg: ORtgDiagnostics,
    maybe_raw_o_rtg: float | None,
) -> tuple[float, float] | None:
    """Apply a missing-possession correction factor to an ``ORtgDiagnostics`` dict in place.

    Faithful port of ``RatingUtils.adjustOffRatingStats`` (``RatingUtils.ts:993-1033``).
    Genuinely public upstream (called from ``LineupTableUtils.ts`` after a
    lineup-level pts/poss reconciliation), so this port is public too.
    Recomputes the productivity fields via :func:`build_productivity`
    (reused, not re-derived).

    **Landmine 4** (see module docstring): the ``o_adj = avgEff / defSos or
    1`` recomputation here is unguarded against ``defSos == 0`` -- same
    reachability analysis as landmine 3 (only reachable if the diagnostics
    dict's original :func:`build_o_rtg` call used ``avg_efficiency == 0``).

    Args:
        pts_correction_factor: Points correction factor (e.g. team pts /
            sum of player pts, capped to ``[0.95, 1.05]`` by callers).
        poss_correction_factor: Possession correction factor, same shape.
        mutable_o_rtg: The :data:`ORtgDiagnostics` dict to mutate in place
            (``oRtg``, ``Usage``, ``adjORtg``, ``adjORtgPlus``,
            ``Usage_Bonus``, ``SoS_Bonus``, ``adjPtsFactor``,
            ``adjPossFactor``, and (conditionally) ``Raw_Usage`` are all
            updated).
        maybe_raw_o_rtg: The un-overridden raw ``oRtg`` value (``rawORtg``'s
            ``.value``, or ``None`` when no override was in play), used to
            compute the raw-side return.

    Returns:
        ``(new_raw_o_rtg, raw_adj_o_rtg_plus)`` when both
        ``mutable_o_rtg["Raw_Usage"]`` and ``maybe_raw_o_rtg`` are not
        ``None``; otherwise ``None`` (``_.isNil`` semantics -- an explicit
        ``0`` does NOT count as nil).

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_ratings import build_o_rtg, adjust_off_rating_stats

            _, _, raw_o_rtg, _, o_diags = build_o_rtg(player, {}, {}, 100.0, True, False)
            maybe_raw = raw_o_rtg["value"] if raw_o_rtg else None
            adjust_off_rating_stats(1.1, 0.9, o_diags, maybe_raw)
            print(o_diags["oRtg"], o_diags["adjORtgPlus"])

    See Also:
        * `hoopR`_ -- R-side college basketball data + on/off analysis.
        * `wehoop`_ -- women's college basketball counterpart.

    .. _hoopR: https://hoopR.sportsdataverse.org
    .. _wehoop: https://wehoop.sportsdataverse.org
    """
    correction_factor = pts_correction_factor / (poss_correction_factor or 1)
    new_o_rtg = mutable_o_rtg["oRtg"] * correction_factor
    new_usage = mutable_o_rtg["Usage"] * poss_correction_factor
    mutable_o_rtg["oRtg"] = new_o_rtg
    mutable_o_rtg["Usage"] = new_usage

    productivity = build_productivity(
        mutable_o_rtg["oRtg"],
        mutable_o_rtg["avgEff"] / mutable_o_rtg["defSos"] or 1,
        mutable_o_rtg["Usage"],
        mutable_o_rtg["avgEff"],
    )
    mutable_o_rtg["adjORtg"] = productivity["Adj_ORtg"]
    mutable_o_rtg["adjORtgPlus"] = productivity["Adj_ORtgPlus"]
    mutable_o_rtg["Usage_Bonus"] = productivity["Usage_Bonus"]
    mutable_o_rtg["SoS_Bonus"] = productivity["SoS_Bonus"]
    mutable_o_rtg["adjPtsFactor"] = pts_correction_factor
    mutable_o_rtg["adjPossFactor"] = poss_correction_factor

    raw_usage = mutable_o_rtg.get("Raw_Usage")
    if raw_usage is None or maybe_raw_o_rtg is None:
        return None

    mutable_o_rtg["Raw_Usage"] = raw_usage * poss_correction_factor
    new_raw_o_rtg = maybe_raw_o_rtg * correction_factor
    raw_productivity = build_productivity(
        new_raw_o_rtg,
        mutable_o_rtg["avgEff"] / mutable_o_rtg["defSos"] or 1,
        mutable_o_rtg["Raw_Usage"],
        mutable_o_rtg["avgEff"],
    )
    return (new_raw_o_rtg, raw_productivity["Adj_ORtgPlus"])
