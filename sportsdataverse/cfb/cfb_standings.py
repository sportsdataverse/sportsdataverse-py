"""College football standings, tiebreakers, and CFP seeding.

Engine design adapted from nflseedR (MIT, Sebastian Carl & Lee Sharpe):
https://nflseedr.com. Architecture mirrors nflseedR's
``standings_init -> ranks -> seeds`` pipeline (``R/standings.R``,
``R/standings_init.R``, ``R/conference_tiebreaker.R``) with the CFB
adaptations from the shared seedr-port spec.

CFB simplifications (documented deliberately — the R ``cfbseedR`` port takes the
same restart rule (sportsdataverse/cfbseedR#13), so outputs cross-validate):

* **Conferences instead of divisions.** Standings group by ``conference``;
  there is no division layer and no draft order.
* **Independents** (``conference`` null or ``"FBS Independents"``) are
  included in overall standings but excluded from conference ranks
  (``conf_rank`` is null) and can never be conference champions.
* **The two-team Pac-12 of 2024 and 2025** is ranked but has no champion (and
  :func:`sportsdataverse.cfb.cfb_simulations` gives it no title game): with
  two members it had neither. cfbseedR still crowns its first-ranked team.
* **Generic tiebreaker cascade.** Real CFB tiebreakers are per-conference;
  this engine applies one documented cascade to every conference:
  conference win pct (primary sort) -> head-to-head among tied ->
  record vs common conference opponents (min 1) -> SOV -> SOS ->
  conference point differential -> coin flip. Steps are gated
  by ``tiebreaker_depth`` exactly like nflseedR
  (``RANDOM=0 < PRE-SOV=1 < SOS=2 < POINTS=3``).
* **Record semantics.** Overall W/L/T counts ALL played games. The
  conference record counts only ``game_type == "REG"`` games between two teams of the same
  conference, minus any the schedule flags ``conf_game == False``. ``CONF_CHAMP`` games count
  toward the overall record and decide the conference champion, but NOT the conference record/rank.
* **SOV/SOS are conference-scoped** (cross-validation ruling — UNLIKE
  nflseedR's overall-REG, games-weighted convention). Both use only
  conference REG games and the opponents' conference win pct:
  both are POOLED like cfbseedR's — ``sos`` = the conference opponents'
  summed conference wins (ties count half) over their summed conference
  games, one term per game played (a twice-played opponent counts twice);
  ``sov`` = the same over conference victories only. Independents and
  teams without conference games/wins get 0.0. The ENTIRE tiebreaker
  cascade (head-to-head, common opponents, SOV, SOS, point differential)
  is likewise scoped to conference REG games.
* **Official per-conference tiebreakers (registry).** ``CONFERENCE_TIEBREAKERS``
  registers the official procedures for the SEC, Big Ten, Big 12, ACC, MAC,
  American, Conference USA, Mountain West, Sun Belt and (from 2026) the
  re-formed Pac-12 (cfbseedR 0.3.0 parity) as season-scoped epochs of plain
  rung-dict lists; any conference not in the registry, and the Pac-12 before
  2026, uses the generic cascade above. Every cascade — generic included — restarts
  at its first rung after a partial elimination (see ``_pick_winner``).
  Registry cascades
  always run in full (``tiebreaker_depth`` gates only the generic fallback).
  An epoch applies from its ``from`` season: games keyed by ``season`` (or an
  explicit ``season=``) resolve per season, plain ``sim`` ids use the current
  rules — so the ACC's 2026 policy (head-to-head, SportSource Team Success
  Ranking, draw, plus the alternate-game-count candidate pool) applies from
  2026 while earlier ACC seasons keep the 2024 cascade. Likewise the MAC's
  2025 order (SportSource right after common opponents, then order of finish,
  then opponents' win pct) and Conference USA's 2025 policy (common opponents,
  their top-down descent, average computer ranking, opponents' win pct) apply
  from 2025, with their 2024 procedures before that; the Pac-12's 2026 procedure adds a ``two_team`` rung
  list that replaces ``rungs`` once two teams remain tied. Optional ``teams``
  columns ``conf_division`` (division format: each division's best eligible
  team takes a top rank, as in the 2026 Sun Belt) and ``postseason_eligible`` (an
  explicit ``False`` team cannot hold a championship-game berth; its games
  still count) feed the same ranking.
  Adopted ambiguity resolutions (per the shared design brief): "combined win
  percentage of conference opponents" is POOLED (sum of opponents' conference
  wins / sum of their conference games, opponents counted once per game
  played) — the same quantity as the ``sos`` column; the Big 12
  grouped-ties descent rule (compare records vs a tied group of common
  opponents collectively, prior to that group's own tiebreak) applies to ALL
  registry descent rungs, and the SEC, Big Ten, ACC, Big 12, MAC and CUSA rungs
  (``common_only``) descend only over opponents every tied team played, as
  their policies say "common conference opponents played by all other teams
  involved in the tie" (the Sun Belt's "next highest position" rung does not;
  ``ponytail:`` the SEC's head-to-head split of a tied opponent pair and the
  ACC's "with ties broken" opponent order are read as the collective group —
  across the completed 2014-2026 seasons only two 2014 ACC ranks would move;
  sportsdataverse/sportsdataverse-py#1140); multi-team combined head-to-head applies only when
  every tied pair played (otherwise only the defeated-all elimination
  applies, seeding the team that beat every other tied team it played;
  ``ponytail:`` the symmetric lost-to-all elimination is NOT separately
  modeled — its poor within-group record already surfaces at
  ``record_vs_common``/``opp_conf_win_pct`` in practice, a documented
  first-cut simplification, see ``_apply_h2h``). After each team is seeded
  or eliminated the procedure RESTARTS from rung 1 with the remaining set,
  and a reduction to two switches to the 2-team walk. The Big 12's
  published policy: "After one team has an advantage and is 'seeded,' all
  remaining teams in the multiple-team tiebreaker will repeat the
  tie-breaking procedure. If at any point the multiple-team tie is reduced
  to two teams, the two-team tie-breaking procedure will be applied." The
  SEC's procedure restarts the same way (a team that beats every other
  tied team it played, or loses to all of them, sends the survivors back
  to rung 1), so a rung that KEEPS every candidate just advances.
  Descending the rung list on the survivors instead applies comparisons
  the policy never reaches. The SEC capped scoring margin is per-game
  (42 scored / 48 allowed), summed across conference games. Under registry
  conferences ``conf_rank`` 1-2 are the championship-game participants.
  Rungs whose optional inputs are absent (per-game points, an FBS/FCS
  ``division`` flag on ``teams``, analytics ratings, CFP rankings, APR, a
  ``conf_division`` column) are skipped deterministically; each skip is
  recorded in ``tiebreak_notes`` (see :func:`cfb_standings`). Big 12
  NCAA-exempt games are not modeled.
* **CFP selection rule evolves by season.** :func:`cfb_playoff_seeds` holds
  every rule in ONE function: the 24-team field from 2027 (P4 champions,
  best-ranked Group-of-6 team, at-large), the 12-team rule of 2026 (the same
  plus Notre Dame if top 12) and that of 2024-2025 (5 highest-ranked
  champions, at-large).
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from typing import Any, TypeAlias as _TypeAlias, cast
from collections.abc import Callable, Sequence

import numpy as np
import pandas as _pd
import polars as pl

from sportsdataverse.cfb.cfb_tiebreaker_rules import CONFERENCE_TIEBREAKERS, _conf_rules, _Rung
from sportsdataverse.cfb.model_vars import (
    CFB_CFP_24_TEAMS_FROM,
    CFB_CFP_AUTOBID_2026_FROM,
    CFB_CFP_CHAMPION_BYES_THROUGH,
)

__all__ = ["cfb_standings", "cfb_playoff_seeds", "cfb_games_from_schedule", "CONFERENCE_TIEBREAKERS"]

TIEBREAKER_DEPTHS: dict[str, int] = {"RANDOM": 0, "PRE-SOV": 1, "SOS": 2, "POINTS": 3}
INDEPENDENT_LABEL = "FBS Independents"
_VALID_GAME_TYPES = ("REG", "CONF_CHAMP", "POST")

# rec map: sim -> team -> opp -> [outcome_points, n_games] (conference REG games only)
_RecMap = dict[Any, dict[str, dict[str, list[float]]]]
_RecSim = dict[str, dict[str, list[float]]]
# per-team cascade metrics: metric name -> value (None = optional input unavailable)
_Metrics = dict[str, dict[str, float | None]]

FrameLike: _TypeAlias = pl.DataFrame | _pd.DataFrame

# ponytail: caps are module constants (only the SEC / Big 12 use these rungs);
# the registry rung params carry them for cross-language fidelity — make the
# precompute read the rung params if a conference ever registers different caps.
_SEC_OFF_CAP = 42.0
_SEC_DEF_CAP = 48.0
_B12_FCS_CAP = 1


def _to_polars(df: FrameLike) -> pl.DataFrame:
    if isinstance(df, pl.DataFrame):
        return df
    return pl.from_pandas(df)


def _team_id(df: pl.DataFrame, col: str) -> pl.Expr:
    """Team key as Utf8; float ids go through Int64 first so 87.0 joins as "87", never "87.0"."""
    c = pl.col(col)
    if df.schema[col].is_float():
        c = c.fill_nan(None).cast(pl.Int64)
    return c.cast(pl.Utf8).alias(col)


def _is_independent(col: str = "conference") -> pl.Expr:
    return pl.col(col).is_null() | (pl.col(col) == INDEPENDENT_LABEL)


def _validate_teams(teams: FrameLike) -> pl.DataFrame:
    t = _to_polars(teams)
    for c in ("team", "conference"):
        if c not in t.columns:
            raise ValueError(f"`teams` must contain a `{c}` column")
    cols = [_team_id(t, "team"), pl.col("conference").cast(pl.Utf8)]
    if "division" in t.columns:  # optional FBS/FCS flag (Big 12 total_wins FCS cap)
        cols.append(pl.col("division").cast(pl.Utf8))
    if "conf_division" in t.columns:  # optional in-conference division (Sun Belt format, div_pct rung)
        cols.append(pl.col("conf_division").cast(pl.Utf8))
    if "postseason_eligible" in t.columns:  # optional; only an explicit False marks a team out
        cols.append(pl.col("postseason_eligible").cast(pl.Boolean))
    t = t.select(cols)
    if t["team"].n_unique() != t.height:
        raise ValueError("`teams` contains duplicate team rows")
    return t


def _validate_games(games: FrameLike) -> pl.DataFrame:
    g = _to_polars(games)
    if "sim" not in g.columns:
        if "season" in g.columns:
            g = g.rename({"season": "sim"})
        else:
            raise ValueError("`games` must contain a `sim` or `season` column")
    required = ("week", "game_type", "home_team", "away_team", "result")
    missing = [c for c in required if c not in g.columns]
    if missing:
        raise ValueError(f"`games` is missing required column(s): {missing}")
    if "neutral" not in g.columns:
        g = g.with_columns(pl.lit(0, dtype=pl.Int64).alias("neutral"))
    bad = g.filter(~pl.col("game_type").is_in(list(_VALID_GAME_TYPES)))
    if bad.height > 0:
        raise ValueError(
            f"`games.game_type` must be one of {_VALID_GAME_TYPES}; got {bad['game_type'].unique().to_list()}"
        )
    cols = [
        pl.col("sim").cast(pl.Int64),
        pl.col("week").cast(pl.Int64),
        pl.col("game_type").cast(pl.Utf8),
        _team_id(g, "home_team"),
        _team_id(g, "away_team"),
        pl.col("result").cast(pl.Float64),
        pl.col("neutral").cast(pl.Int64),
    ]
    if "home_points" in g.columns and "away_points" in g.columns:
        # optional per-game points (SEC capped-scoring-margin tiebreaker input)
        cols += [pl.col("home_points").cast(pl.Float64), pl.col("away_points").cast(pl.Float64)]
    if "conf_game" in g.columns:
        # optional schedule flag: an explicit False keeps a same-conference game out of conference play
        cols.append(pl.col("conf_game").cast(pl.Boolean))
    return g.select(cols)


def _double_games(g: pl.DataFrame) -> pl.DataFrame:
    """Long form: one row per (game, perspective team), played games only."""
    has_pts = "home_points" in g.columns and "away_points" in g.columns
    # explicit conf_game False -> not a conference game; null / absent -> derive from the two conferences
    not_conf = (pl.col("conf_game") == False).fill_null(False) if "conf_game" in g.columns else pl.lit(False)  # noqa: E712

    def side(us: str, them: str, sign: int) -> pl.DataFrame:
        pts = [pl.col(f"{x}_points") if has_pts else pl.lit(None, dtype=pl.Float64) for x in (us, them)]
        return g.select(
            "sim", "week", "game_type", pl.col(f"{us}_team").alias("team"), pl.col(f"{them}_team").alias("opp"),
            (sign * pl.col("result")).alias("result"), pts[0].alias("pf"), pts[1].alias("pa"), not_conf.alias("_not_conf"),
        )  # fmt: skip

    dg = pl.concat([side("home", "away", 1), side("away", "home", -1)]).filter(pl.col("result").is_not_null())
    return dg.with_columns(
        pl.when(pl.col("result") > 0).then(1.0).when(pl.col("result") < 0).then(0.0).otherwise(0.5).alias("outcome")
    )


def _conference_games(dg: pl.DataFrame, t: pl.DataFrame) -> pl.DataFrame:
    dg_reg = dg.filter(pl.col("game_type") == "REG")
    return (
        dg_reg.join(t.rename({"conference": "team_conf"}), on="team", how="left")
        .join(t.rename({"team": "opp", "conference": "opp_conf"}), on="opp", how="left")
        .filter((pl.col("team_conf") == pl.col("opp_conf")) & ~_is_independent("team_conf") & ~pl.col("_not_conf"))
    )


def _team_records(games: pl.DataFrame, prefix: str) -> pl.DataFrame:
    return games.group_by("sim", "team").agg(
        pl.len().cast(pl.Int64).alias(f"{prefix}games"),
        (pl.col("outcome") == 1.0).sum().cast(pl.Int64).alias(f"{prefix}wins"),
        (pl.col("outcome") == 0.0).sum().cast(pl.Int64).alias(f"{prefix}losses"),
        (pl.col("outcome") == 0.5).sum().cast(pl.Int64).alias(f"{prefix}ties"),
        pl.col("result").sum().cast(pl.Float64).alias(f"{prefix}pd"),
    )


def _conference_strength(dgc: pl.DataFrame, conf: pl.DataFrame) -> pl.DataFrame:
    # Conference-scoped, POOLED SOV/SOS (cfbseedR's formula): opponents' summed
    # conference wins over their summed conference games — every conference
    # game for SOS (also the registry's `opp_conf_win_pct` rung), conference
    # victories only for SOV. Every opp in `dgc` has a `conf` row (it played
    # at least this conference game), so the join never misses.
    opp_rec = conf.select(
        "sim",
        pl.col("team").alias("opp"),
        (pl.col("conf_wins") + 0.5 * pl.col("conf_ties")).cast(pl.Float64).alias("_opp_w"),
        pl.col("conf_games").cast(pl.Float64).alias("_opp_g"),
    )
    won = pl.col("outcome") == 1.0
    return (
        dgc.join(opp_rec, on=["sim", "opp"], how="left")
        .group_by("sim", "team")
        .agg(
            (pl.col("_opp_w").filter(won).sum() / pl.col("_opp_g").filter(won).sum()).alias("sov"),
            (pl.col("_opp_w").sum() / pl.col("_opp_g").sum()).alias("sos"),
        )
        # no conference win -> 0/0 -> sov 0.0 (R's if_else)
        .with_columns(pl.col("sov", "sos").fill_nan(0.0).cast(pl.Float64))
        .with_columns(pl.col("sos").alias("_opp_wp_pooled"))
    )


def _capped_margin(dgc: pl.DataFrame) -> pl.DataFrame:
    # SEC capped relative scoring margin over conference games (per game:
    # points scored capped at 42, points allowed capped at 48); null when any
    # conference game lacks per-game points (the rung is then skipped + noted).
    return (
        dgc.group_by("sim", "team")
        .agg(
            (pl.col("pf").is_null() | pl.col("pa").is_null()).sum().alias("_pts_null"),
            (
                pl.min_horizontal(pl.col("pf"), pl.lit(_SEC_OFF_CAP))
                - pl.min_horizontal(pl.col("pa"), pl.lit(_SEC_DEF_CAP))
            )
            .sum()
            .alias("_cm_sum"),
        )
        .with_columns(
            pl.when(pl.col("_pts_null") > 0)
            .then(None)
            .otherwise(pl.col("_cm_sum"))
            .cast(pl.Float64)
            .alias("_capped_margin")
        )
        .select("sim", "team", "_capped_margin")
    )


def _capped_wins(dg: pl.DataFrame, t: pl.DataFrame) -> pl.DataFrame:
    # Big 12 total wins with the FCS cap (max `_B12_FCS_CAP` wins vs an
    # FCS-or-lower opponent counted). An opponent counts as FCS-or-lower when
    # it is absent from `teams` entirely, or carries a non-FBS `division`.
    # Null column when `teams` has no `division` flag (fallback: raw wins + note).
    opp_info = t.select(
        pl.col("team").alias("opp"),
        pl.col("division").alias("_opp_div"),
        pl.lit(True).alias("_opp_known"),
    )
    is_fcs = ~pl.col("_opp_known").fill_null(False) | (
        pl.col("_opp_div").is_not_null() & (pl.col("_opp_div").str.to_lowercase() != "fbs")
    )
    return (
        dg.join(opp_info, on="opp", how="left")
        .group_by("sim", "team")
        .agg(
            ((pl.col("outcome") == 1.0) & is_fcs).sum().cast(pl.Float64).alias("_fcs_w"),
            (pl.col("outcome") == 1.0).sum().cast(pl.Float64).alias("_all_w"),
        )
        .with_columns(
            (pl.col("_all_w") - pl.col("_fcs_w") + pl.min_horizontal(pl.col("_fcs_w"), pl.lit(float(_B12_FCS_CAP))))
            .cast(pl.Float64)
            .alias("_capped_wins")
        )
        .select("sim", "team", "_capped_wins")
    )


def _division_pct(dgc: pl.DataFrame, t: pl.DataFrame) -> pl.DataFrame:
    # div_pct rung input: win pct over conference REG games vs same-division
    # opponents (0.0 with no such game); null column without `conf_division`.
    return (
        dgc.join(t.select("team", pl.col("conf_division").alias("_td")), on="team", how="left")
        .join(t.select(pl.col("team").alias("opp"), pl.col("conf_division").alias("_od")), on="opp", how="left")
        .filter(pl.col("_td").is_not_null() & (pl.col("_td") == pl.col("_od")))
        .group_by("sim", "team")
        .agg(pl.col("outcome").mean().cast(pl.Float64).alias("_div_pct"))
    )


def _standings_base(g: pl.DataFrame, t: pl.DataFrame) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Raw standings (records, pct, SOV/SOS) per (sim, team) + doubled REG frame."""
    dg = _double_games(g)
    sims = g.select("sim").unique()
    base = sims.join(t, how="cross")
    dgc = _conference_games(dg, t)
    overall = _team_records(dg, "")
    conf = _team_records(dgc, "conf_")
    sovsos = _conference_strength(dgc, conf)

    # cfp_ranked_final_week rung input: did the team win every conference REG
    # game of its final conference-game week?
    final_win = (
        dgc.filter(pl.col("week") == pl.col("week").max().over("sim", "team"))
        .group_by("sim", "team")
        .agg((pl.col("outcome") == 1.0).all().alias("_final_conf_win"))
    )

    st = (
        base.join(overall, on=["sim", "team"], how="left")
        .join(conf, on=["sim", "team"], how="left")
        .join(sovsos, on=["sim", "team"], how="left")
        .with_columns(
            pl.col("games", "wins", "losses", "ties").fill_null(0),
            pl.col("conf_games", "conf_wins", "conf_losses", "conf_ties").fill_null(0),
            # ponytail: pd/conf_pd/sov/sos filled 0.0 for zero-game teams (nflseedR uses NA
            # for conf_pd) — the cascade only compares same-conference teams, all of which
            # have conference games in practice.
            pl.col("pd", "conf_pd", "sov", "sos", "_opp_wp_pooled").fill_null(0.0),
        )
    )
    if "home_points" in g.columns and "away_points" in g.columns:
        st = st.join(_capped_margin(dgc), on=["sim", "team"], how="left")
    else:
        st = st.with_columns(pl.lit(None, dtype=pl.Float64).alias("_capped_margin"))
    if "division" in t.columns:
        st = st.join(_capped_wins(dg, t), on=["sim", "team"], how="left").with_columns(
            # division flag present: teams with no played games simply have 0 capped wins
            pl.col("_capped_wins").fill_null(0.0)
        )
    else:
        # no `division` flag on `teams`: degrade to uncapped wins (Part 2 of the design
        # brief: "without it count all wins + note") rather than skip the rung outright.
        st = st.with_columns(pl.col("wins").cast(pl.Float64).alias("_capped_wins"))
    st = st.join(final_win, on=["sim", "team"], how="left").with_columns(pl.col("_final_conf_win").fill_null(False))
    if "conf_division" in t.columns:
        st = st.join(_division_pct(dgc, t), on=["sim", "team"], how="left").with_columns(
            pl.col("_div_pct").fill_null(0.0)
        )
    else:
        st = st.with_columns(pl.lit(None, dtype=pl.Float64).alias("_div_pct"))
    st = st.with_columns(
        pl.when(pl.col("games") > 0)
        .then((pl.col("wins") + 0.5 * pl.col("ties")) / pl.col("games"))
        .otherwise(0.0)
        .cast(pl.Float64)
        .alias("win_pct"),
        pl.when(pl.col("conf_games") > 0)
        .then((pl.col("conf_wins") + 0.5 * pl.col("conf_ties")) / pl.col("conf_games"))
        .otherwise(0.0)
        .cast(pl.Float64)
        .alias("conf_pct"),
    )
    return st, dgc


def _build_rec_map(dg_conf: pl.DataFrame) -> _RecMap:
    """Per-sim head-to-head map from doubled conference REG games.

    ponytail: python dict build — O(rows) and fine at test/sim scale (100 sims);
    vectorize per-step if 10k-sim standings ever become a hot path.
    """
    rec: _RecMap = {}
    for sim, team, opp, outcome in dg_conf.select("sim", "team", "opp", "outcome").iter_rows():
        d = rec.setdefault(sim, {}).setdefault(team, {}).setdefault(opp, [0.0, 0.0])
        d[0] += outcome
        d[1] += 1.0
    return rec


def _keep_max(cands: list[str], key: dict[str, float]) -> list[str]:
    m = max(key[c] for c in cands)
    return [c for c in cands if key[c] >= m - 1e-12]


def _pct_vs(rec_sim: dict[str, dict[str, list[float]]], team: str, opps: Sequence[str]) -> tuple[float, float]:
    pts, n = 0.0, 0.0
    d = rec_sim.get(team, {})
    for o in opps:
        if o in d:
            pts += d[o][0]
            n += d[o][1]
    return pts, n


@dataclass
class _TieCtx:
    """Per-(sim, conference) tiebreak context threaded through rung dispatch.

    ``notes`` is the shared, mutable ``tiebreak_notes`` list for the whole
    :func:`cfb_standings` call (see the module docstring's "Official
    per-conference tiebreakers" section) — messages are deduplicated so a
    rung skipped across many tied groups/sims only logs once.
    """

    conf_name: str
    conf_pct_by_team: dict[str, float]
    division_absent: bool
    notes: list[str]
    two_team_rungs: list[_Rung] | None = None

    def note(self, msg: str) -> None:
        if msg not in self.notes:
            self.notes.append(msg)


def _apply_h2h(
    cands: list[str], rec_sim: dict[str, dict[str, list[float]]], generic: bool, round_robin_only: bool = False
) -> list[str]:
    """Head-to-head rung: generic vs registry multi-team semantics (``round_robin_only``: no defeated-all)."""
    if generic or len(cands) == 2:
        # generic cascade (byte-identical to the pre-registry implementation) and the
        # registry's 2-team walk (same aggregate-vs-the-rest computation for n=2).
        h2h = {c: _pct_vs(rec_sim, c, [x for x in cands if x != c]) for c in cands}
        if all(n > 0 for _, n in h2h.values()):
            return _keep_max(cands, {c: p / n for c, (p, n) in h2h.items()})
        return cands
    # registry multi-team (3+ tied): combined head-to-head only applies when every
    # tied pair actually played each other; otherwise only the defeated-all /
    # lost-to-all elimination applies (ambiguity resolution 3 in the design brief).
    pairs_played = all(rec_sim.get(a, {}).get(b, [0.0, 0.0])[1] > 0 for a in cands for b in cands if a != b)
    if pairs_played:
        pct = {c: _pct_vs(rec_sim, c, [x for x in cands if x != c]) for c in cands}
        return _keep_max(cands, {c: (p / n if n > 0 else 0.0) for c, (p, n) in pct.items()})
    if round_robin_only:
        return cands
    for c in cands:
        others = [o for o in cands if o != c]
        recs = [rec_sim.get(c, {}).get(o) for o in others]
        if all(r is not None and r[1] > 0 for r in recs):
            assert recs  # narrows Optional for mypy; guarded by the all() above
            if all(r[0] == r[1] for r in recs if r is not None):
                return [c]  # defeated every other tied team it played -> sole front-runner
            # ponytail: lost-to-all elimination (a team that lost every head-to-head it
            # played within the group) is not separately modeled as a back-of-group
            # placement — its poor within-group record already surfaces at
            # record_vs_common / opp_conf_win_pct in the rungs below, which is a
            # documented simplification for this first cut. Upgrade path: track an
            # explicit "confirmed-last" set here if a real fixture needs it.
    return cands


def _apply_record_vs_common(cands: list[str], rec_sim: dict[str, dict[str, list[float]]]) -> list[str]:
    """Record vs ALL common conference opponents of the tied set (min 1 shared opponent)."""
    if len(cands) <= 1:
        return cands
    opp_sets = [set(rec_sim.get(c, {})) for c in cands]
    commons = set.intersection(*opp_sets) - set(cands) if opp_sets else set()
    if not commons:
        return cands
    vs = {c: _pct_vs(rec_sim, c, sorted(commons)) for c in cands}
    return _keep_max(cands, {c: (p / n if n > 0 else 0.0) for c, (p, n) in vs.items()})


def _apply_record_vs_common_desc(
    cands: list[str],
    rec_sim: dict[str, dict[str, list[float]]],
    conf_pct_by_team: dict[str, float],
    common_only: bool = False,
) -> list[str]:
    """Descend the conference standings (best to worst) comparing vs each common
    opponent (or tied GROUP of opponents, compared collectively — the Big 12
    grouped-ties rule, adopted for all registry descent rungs per ambiguity 2).

    ``common_only`` (the SEC, Big Ten, ACC, Big 12, MAC and CUSA rungs) descends only over
    opponents that EVERY tied team played: the Big Ten and Big 12 policies say
    "common conference opponents played by all other teams involved in the
    tie", and the SEC and ACC steps compare "common" opponents the same way.
    Without it a tier counts once each tied team played any one of its teams,
    so the 2025 ACC's 4-4 tier (Clemson, Louisville, California, Wake Forest),
    none of which all five 6-2 teams played, cut that tie to Duke and Georgia
    Tech, where the ACC ruled the step could not separate the five. The Sun
    Belt rung ("the team in the next highest position in the final divisional
    standings") keeps the looser reading.
    """
    others = [team for team in conf_pct_by_team if team not in cands]
    if common_only:
        commons = set.intersection(*(set(rec_sim.get(c, {})) for c in cands))
        others = [team for team in others if team in commons]
    tiers: dict[float, list[str]] = {}
    for team in others:
        tiers.setdefault(round(conf_pct_by_team[team], 9), []).append(team)
    for pct in sorted(tiers, reverse=True):
        group = tiers[pct]
        vs = {c: _pct_vs(rec_sim, c, group) for c in cands}
        if all(n > 0 for _, n in vs.values()):
            reduced = _keep_max(cands, {c: p / n for c, (p, n) in vs.items()})
            if len(reduced) < len(cands):
                return reduced
    return cands


# Rungs with a higher-is-better value for every team. Total wins uses
# the FCS-capped count, which equals raw wins when division is absent.
_MAX_METRIC = {
    "sov": "sov",
    "sos": "sos",
    "conf_pd": "conf_pd",
    "opp_conf_win_pct": "opp_wp_pooled",
    "total_wins": "capped_wins",
}
# Do not rank a partially observed field. Each missing value makes the
# entire group fall through to the next rung with the reason recorded.
_OPTIONAL_METRIC = {
    "capped_scoring_margin": ("capped_margin", "no home_points/away_points on games"),
    "analytics_rating": ("analytics_rating", "no tiebreaker_data.analytics_ratings supplied"),
    "apr": ("apr", "no tiebreaker_data.apr supplied"),
    "div_pct": ("div_pct", "no conf_division column on teams"),
}


def _apply_cfp_rank(cands: list[str], kind: str, metrics: _Metrics, ctx: _TieCtx) -> list[str]:
    """Only the final-week rule requires a win and breaks equal ranks by sorted order."""
    ranks = {c: metrics[c]["cfp_rank"] for c in cands}
    if all(v is None for v in ranks.values()):
        ctx.note(f"{ctx.conf_name}: {kind} skipped (no tiebreaker_data.cfp_rankings supplied, or no tied team ranked)")
        return cands
    if kind == "cfp_ranking":
        return _keep_max(cands, {c: -float("inf") if r is None else -float(r) for c, r in ranks.items()})
    # cands is sorted, so min() keeps the first of equal ranks (R's which.min)
    rank_key = {c: float("inf") if r is None else r for c, r in ranks.items()}
    best = min(cands, key=rank_key.__getitem__)
    if metrics[best]["final_conf_win"]:
        return [best]
    ctx.note(
        f"{ctx.conf_name}: cfp_ranked_final_week fell through (best-ranked tied team lost its final conference game)"
    )
    return cands


def _apply_rung(
    cands: list[str],
    rung: _Rung,
    metrics: _Metrics,
    rec_sim: dict[str, dict[str, list[float]]],
    ctx: _TieCtx,
    rng: np.random.Generator,
) -> list[str]:
    kind = rung["kind"]
    if kind == "h2h":
        return _apply_h2h(
            cands, rec_sim, generic=bool(rung.get("generic")), round_robin_only=bool(rung.get("round_robin_only"))
        )
    if kind == "record_vs_common":
        return _apply_record_vs_common(cands, rec_sim)
    if kind == "record_vs_common_desc":
        return _apply_record_vs_common_desc(
            cands, rec_sim, ctx.conf_pct_by_team, common_only=bool(rung.get("common_only"))
        )
    if kind in _MAX_METRIC:
        if kind == "total_wins" and ctx.division_absent:
            ctx.note(
                f"{ctx.conf_name}: total_wins FCS cap not applied "
                "(no division column on teams; using uncapped win totals)"
            )
        metric = _MAX_METRIC[kind]
        return _keep_max(cands, {c: cast(float, metrics[c][metric]) for c in cands})
    if kind in _OPTIONAL_METRIC:
        metric, why = _OPTIONAL_METRIC[kind]
        vals = {c: metrics[c][metric] for c in cands}
        if any(v is None for v in vals.values()):
            ctx.note(f"{ctx.conf_name}: {kind} skipped ({why})")
            return cands
        return _keep_max(cands, cast(dict[str, float], vals))
    if kind in ("cfp_ranked_final_week", "cfp_ranking"):
        return _apply_cfp_rank(cands, kind, metrics, ctx)
    if kind == "coin_toss":
        return [str(rng.choice(sorted(cands)))]
    raise ValueError(f"unknown tiebreak rung kind: {kind!r}")


def _pick_winner(
    tied: list[str],
    metrics: _Metrics,
    rec_sim: dict[str, dict[str, list[float]]],
    rungs: list[_Rung],
    depth: int,
    rng: np.random.Generator,
    ctx: _TieCtx,
) -> str:
    """Reduce a tied set through ``rungs``; a trailing ``coin_toss`` rung always
    resolves whatever remains (both the generic cascade and every registry
    cascade end with one). ``min_depth`` (only present on generic rungs) gates
    by ``tiebreaker_depth`` exactly as before; registry rungs have no
    ``min_depth`` key and therefore always run (official procedures run in
    full — see the module docstring).

    An elimination restarts the procedure at rung 1: termination is safe
    because every rung returns a subset, so a restart requires a strict size
    decrease (bounded by tie size - 1) and a rung that keeps every candidate
    advances.

    ``ponytail:`` the Sun Belt, American and Mountain West texts restart only
    once a tie is cut to two ("remaining teams will continue down the
    tiebreaker" otherwise); that variant is not modeled because no completed
    2014-2026 season ranks differently under it. Add a per-epoch restart flag
    if one ever does.
    """
    cands = sorted(tied)
    i = 0
    two = ctx.two_team_rungs  # a separate two-team list (Pac-12 2026) takes over once two remain (after a restart)
    while i < len(walk := two if two is not None and len(cands) == 2 else rungs) and len(cands) > 1:
        rung = walk[i]
        min_depth = rung.get("min_depth")
        if isinstance(min_depth, int) and depth < min_depth:
            i += 1
            continue
        before = len(cands)
        cands = _apply_rung(cands, rung, metrics, rec_sim, ctx, rng)
        # An elimination restarts the procedure on the survivors: their
        # head-to-heads and common opponents are not the ones just tested.
        i = 0 if len(cands) < before else i + 1
    if len(cands) > 1:
        return str(rng.choice(sorted(cands)))
    return cands[0]


def _order_tied(
    tied: list[str],
    metrics: _Metrics,
    rec_sim: dict[str, dict[str, list[float]]],
    rungs: list[_Rung],
    depth: int,
    rng: np.random.Generator,
    ctx: _TieCtx,
) -> list[str]:
    """Peel one winner at a time from the tied set, restarting the full rung
    list on the shrinking remainder each time — this loop IS the "restart from
    rung 1 with the remaining set" rule for registry conferences, and the peel
    is unchanged from the pre-registry generic behavior. ``_pick_winner`` adds
    the second half of the rule: a rung that eliminates teams restarts within
    the pick.
    """
    ordered: list[str] = []
    remaining = sorted(tied)
    while len(remaining) > 1:
        winner = _pick_winner(remaining, metrics, rec_sim, rungs, depth, rng, ctx)
        ordered.append(winner)
        remaining.remove(winner)
    return ordered + remaining


def _order_set(
    team_set: list[str],
    pct_by_team: dict[str, float],
    *,
    pool: str | None = None,
    wl: dict[str, tuple[int, int]],
    metrics: _Metrics,
    rec_sim: _RecSim,
    rungs: list[_Rung],
    depth: int,
    rng: np.random.Generator,
    ctx_args: tuple[str, bool, list[str], list[_Rung] | None],
) -> list[str]:
    """Order ``team_set``: win-pct tiers (rounded to kill float fuzz), tiebreak
    walk inside each. ``pct_by_team`` is the descent-rung universe (the whole
    conference, or one division); ``wl`` maps team -> (conf wins, conf losses).
    """
    conf_name, division_absent, notes, two_team = ctx_args
    ctx = _TieCtx(conf_name, pct_by_team, division_absent, notes, two_team)
    pct = {t: round(pct_by_team[t], 9) for t in team_set}
    if pool == "wins_or_losses":
        # ACC 2026: alternate-game-count teams join the leaders' tier on matching
        # the leaders' win count OR loss count. A team with no decided conference
        # game is never admitted (cfbseedR 0.2.0 admits a 0-0 team on an
        # unbeaten leader's 0 losses — a bug there to fix in the R port).
        top = max(pct.values())
        lw = {wl[t][0] for t in team_set if pct[t] == top}
        ll = {wl[t][1] for t in team_set if pct[t] == top}
        for t in team_set:
            if pct[t] < top and sum(wl[t]) > 0 and (wl[t][0] in lw or wl[t][1] in ll):
                pct[t] = top
    ordered: list[str] = []
    for p in sorted(set(pct.values()), reverse=True):
        tier = [t for t in team_set if pct[t] == p]
        if len(tier) > 1:
            tier = _order_tied(tier, metrics, rec_sim, rungs, depth, rng, ctx)
        ordered += tier
    return ordered


def _division_order(
    teams_in: list[str],
    divs: dict[str, str],
    out: set[str],
    conf_pct: dict[str, float],
    order_set: Callable[[list[str], dict[str, float]], list[str]],
) -> list[str]:
    # division format: each division ranked by the conference procedure,
    # its best ELIGIBLE team is champion; the champions take the top
    # ranks (ordered between themselves), everyone else follows ranked
    # across the whole conference. (cfbseedR 0.2.0 picks the champion
    # before the eligibility filter, so an ineligible winner hands the
    # berth to the other division.)
    by_div: dict[str, list[str]] = {}
    for t in teams_in:
        by_div.setdefault(divs[t], []).append(t)
    champs = []
    for _, members in sorted(by_div.items()):
        div_order = order_set(members, {t: conf_pct[t] for t in members})
        champs.append(next((t for t in div_order if t not in out), div_order[0]))
    champs = order_set(champs, {t: conf_pct[t] for t in champs})
    return champs + order_set([t for t in teams_in if t not in champs], conf_pct)


def _add_conf_ranks(
    st: pl.DataFrame,
    dg_conf: pl.DataFrame,
    depth: int,
    rng: np.random.Generator | None,
    notes: list[str],
    division_absent: bool,
    season_of: Callable[[int], int | None],
) -> pl.DataFrame:
    rec = _build_rec_map(dg_conf)
    if rng is None:
        rng = np.random.default_rng()
    non_ind = st.filter(_is_independent() == False)  # noqa: E712
    rank_rows: list[tuple[int, str, int]] = []
    metric_map = {
        "sov": "sov",
        "sos": "sos",
        "conf_pd": "conf_pd",
        "opp_wp_pooled": "_opp_wp_pooled",
        "capped_margin": "_capped_margin",
        "capped_wins": "_capped_wins",
        "analytics_rating": "_analytics_rating",
        "cfp_rank": "_cfp_rank",
        "apr": "_apr",
        "div_pct": "_div_pct",
        "final_conf_win": "_final_conf_win",
    }
    extra = [c for c in ("conf_division", "postseason_eligible") if c in non_ind.columns]
    cols = ["sim", "conference", "team", "conf_pct", "conf_wins", "conf_losses", *metric_map.values(), *extra]
    # one row pass, grouped in python: per-(sim, conference) frame ops dominated 10k-sim runs
    groups: dict[tuple[int, str], list[dict[str, Any]]] = {}
    for row in non_ind.select(cols).iter_rows(named=True):
        groups.setdefault((row["sim"], str(row["conference"])), []).append(row)
    for sim, conf_name in sorted(groups):
        rows = groups[(sim, conf_name)]
        rungs, pool, two_team = _conf_rules(conf_name, season_of(sim))
        rec_sim = rec.get(sim, {})
        metrics: _Metrics = {r["team"]: {k: r[v] for k, v in metric_map.items()} for r in rows}
        conf_pct = {r["team"]: r["conf_pct"] for r in rows}
        order_set = functools.partial(
            _order_set,
            wl={r["team"]: (r["conf_wins"], r["conf_losses"]) for r in rows},
            metrics=metrics,
            rec_sim=rec_sim,
            rungs=rungs,
            depth=depth,
            rng=rng,
            ctx_args=(conf_name, division_absent, notes, two_team),
        )
        teams_in = [r["team"] for r in rows]
        out = (
            {r["team"] for r in rows if r["postseason_eligible"] is False} if "postseason_eligible" in extra else set()
        )
        divs = {r["team"]: r["conf_division"] for r in rows} if "conf_division" in extra else {}
        if divs and None not in divs.values() and len(set(divs.values())) >= 2:
            ordered = _division_order(teams_in, divs, out, conf_pct, order_set)
        else:
            ordered = order_set(teams_in, conf_pct, pool=pool)
        # stable partition: an explicitly ineligible team cannot hold a CCG berth
        ordered = [t for t in ordered if t not in out] + [t for t in ordered if t in out]
        rank_rows += [(sim, team, i) for i, team in enumerate(ordered, start=1)]
    rank_df = pl.DataFrame(
        rank_rows,
        schema={"sim": pl.Int64, "team": pl.Utf8, "conf_rank": pl.Int64},
        orient="row",
    )
    return st.join(rank_df, on=["sim", "team"], how="left")


# Conferences too small to hold a title game or send a champion to the CFP, by season: the two-team
# Pac-12 (Oregon State, Washington State). The CFP asks for eight members.
_NO_CHAMPION: dict[str, frozenset[int]] = {
    "Pac-12": frozenset({2024, 2025}),
    "Pac-12 Conference": frozenset({2024, 2025}),
}


def _has_no_champion(season_of: Callable[[int], int | None], sims: Sequence[int]) -> pl.Expr:
    """Rows whose conference crowns no champion that season (needs ``sim`` and ``conference``)."""
    # start from a column, not pl.lit(False): polars can't filter a large frame by a bare literal expression
    out = pl.col("sim").is_null()
    for conf, seasons in _NO_CHAMPION.items():
        hit = [sim for sim in sims if season_of(sim) in seasons]
        if hit:
            out = out | ((pl.col("conference") == conf) & pl.col("sim").is_in(hit))
    return out.fill_null(False)


def _add_conf_champ(
    st: pl.DataFrame, g: pl.DataFrame, t: pl.DataFrame, season_of: Callable[[int], int | None]
) -> pl.DataFrame:
    """CONF_CHAMP game winner is champion; conferences without one fall back to conf_rank 1."""
    cc = (
        g.filter((pl.col("game_type") == "CONF_CHAMP") & pl.col("result").is_not_null() & (pl.col("result") != 0))
        .with_columns(
            pl.when(pl.col("result") > 0).then(pl.col("home_team")).otherwise(pl.col("away_team")).alias("champ_team")
        )
        .join(t.rename({"team": "champ_team"}), on="champ_team", how="left")
        .select("sim", "conference", "champ_team")
        .unique(subset=["sim", "conference"], keep="first", maintain_order=True)
    )
    return (
        st.join(cc, on=["sim", "conference"], how="left")
        .with_columns(
            pl.when(_is_independent() | _has_no_champion(season_of, st["sim"].unique().to_list()))
            .then(False)
            .when(pl.col("champ_team").is_not_null())
            .then(pl.col("team") == pl.col("champ_team"))
            .otherwise(pl.col("conf_rank") == 1)
            .fill_null(False)
            .alias("conf_champ")
        )
        .drop("champ_team")
    )


def _with_tiebreaker_data(st: pl.DataFrame, tiebreaker_data: dict[str, FrameLike] | None) -> pl.DataFrame:
    tb = tiebreaker_data or {}
    for key, src, dst in (
        ("analytics_ratings", "rating", "_analytics_rating"),
        ("cfp_rankings", "rank", "_cfp_rank"),
        ("apr", "apr", "_apr"),
    ):
        if key in tb:
            # NaN -> null so a missing value skips the rung (R's anyNA) instead of breaking _keep_max
            raw = _to_polars(tb[key])
            ext = raw.select(_team_id(raw, "team"), pl.col(src).cast(pl.Float64).fill_nan(None).alias(dst))
            if ext["team"].drop_nulls().is_duplicated().any():  # a left join would duplicate standings rows
                raise ValueError(f"`tiebreaker_data[{key!r}]` contains duplicate team rows")
            st = st.join(ext, on="team", how="left")
        else:
            st = st.with_columns(pl.lit(None, dtype=pl.Float64).alias(dst))
    return st


def _standings_result(
    st: pl.DataFrame, playoff_seeds: int | None, rankings: FrameLike | None, season: int | None, season_keyed: bool
) -> pl.DataFrame:
    st = st.select(
        "sim",
        "team",
        "conference",
        "games",
        "wins",
        "losses",
        "ties",
        "win_pct",
        "pd",
        "conf_games",
        "conf_wins",
        "conf_losses",
        "conf_ties",
        "conf_pct",
        "conf_pd",
        "sov",
        "sos",
        "conf_rank",
        "conf_champ",
        *(["division"] if "division" in st.columns else []),  # for cfb_playoff_seeds' FBS filter
    )
    if playoff_seeds is not None:
        rule_2026 = (
            pl.lit(season >= CFB_CFP_AUTOBID_2026_FROM)
            if season is not None
            else (pl.col("sim") >= CFB_CFP_AUTOBID_2026_FROM if season_keyed else pl.lit(True))
        )
        champion_byes = (
            pl.lit(season <= CFB_CFP_CHAMPION_BYES_THROUGH)
            if season is not None
            else (pl.col("sim") <= CFB_CFP_CHAMPION_BYES_THROUGH if season_keyed else pl.lit(False))
        )
        notre_dame_bid = (
            pl.lit(season < CFB_CFP_24_TEAMS_FROM)
            if season is not None
            else (pl.col("sim") < CFB_CFP_24_TEAMS_FROM if season_keyed else pl.lit(True))
        )
        st = _seed_field(st, rankings, playoff_seeds, rule_2026, champion_byes, notre_dame_bid)
    return st.sort(["sim", "conference", "conf_rank", "team"], nulls_last=True)


def _conference_standings(
    games: pl.DataFrame,
    teams: pl.DataFrame,
    depth: int,
    rng: np.random.Generator | None,
    season: int | None,
    season_keyed: bool,
    tiebreaker_data: dict[str, FrameLike] | None,
) -> tuple[pl.DataFrame, list[str]]:
    """Rank each conference and select champions under the same rules for each draw."""

    def season_of(sim: int) -> int | None:
        if season is not None:
            return season
        return sim if season_keyed else None

    st, dg_conf = _standings_base(games, teams)
    st = _with_tiebreaker_data(st, tiebreaker_data)
    notes: list[str] = []
    st = _add_conf_ranks(st, dg_conf, depth, rng, notes, "division" not in teams.columns, season_of)
    return _add_conf_champ(st, games, teams, season_of), notes


def cfb_standings(
    games: FrameLike,
    teams: FrameLike,
    *,
    tiebreaker_depth: str = "SOS",
    playoff_seeds: int | None = None,
    rankings: FrameLike | None = None,
    tiebreaker_data: dict[str, FrameLike] | None = None,
    season: int | None = None,
    return_as_pandas: bool = False,
    rng: np.random.Generator | None = None,
) -> pl.DataFrame | Any:
    """Compute college football standings with conference ranks and champions.

    Adapted from nflseedR (MIT, Sebastian Carl & Lee Sharpe). The module documents CFB-specific
    assumptions and the ``CONFERENCE_TIEBREAKERS`` rules that override the generic cascade.

    Args:
        games: One row per game with ``sim`` or ``season``, ``week``, ``game_type`` (``REG``,
            ``CONF_CHAMP`` or ``POST``), ``home_team``, ``away_team`` and ``result`` (home margin,
            null if unplayed). Optional columns include ``neutral`` (0/1), ``home_points`` and
            ``away_points`` (both required for SEC capped scoring margin), and ``conf_game``.
            A false ``conf_game`` excludes a same-conference matchup from conference records and
            tiebreakers while preserving overall records and Big 12 ``total_wins``.
        teams: ``team`` and ``conference`` (null or ``"FBS Independents"`` for independents).
            Supply ``division`` (FBS/FCS) to cap Big 12 FCS wins and exclude non-FBS teams from
            seeding. Without it, wins are uncapped and the notes explain why. When a conference
            has multiple ``conf_division`` values, eligible division winners take the top ranks
            and championship slots. This field also feeds the Sun Belt division percentage.
            Teams with ``postseason_eligible=False`` rank behind eligible teams but their games count.
        tiebreaker_depth: ``"RANDOM"``, ``"PRE-SOV"``, ``"SOS"`` or ``"POINTS"``. This controls how
            far the generic cascade runs before a coin flip. Official conference rules run in full.
        playoff_seeds: Optional field size for :func:`cfb_playoff_seeds`. Adds ``seed``.
        rankings: Optional committee rankings (``team``, ``rank``) for CFP seeding.
        tiebreaker_data: Optional external inputs for the registry rungs, as a dict of frames:
            ``"analytics_ratings"`` (``team``, ``rating`` — the ``analytics_rating`` rung: Big Ten/Big
            12/ACC/MAC, and the American/CUSA/Mountain West/Sun Belt/Pac-12 metric composites),
            ``"cfp_rankings"`` (``team``, ``rank`` — the ``cfp_ranked_final_week`` clause of the
            American/CUSA/Sun Belt and the Pac-12 two-team ``cfp_ranking`` rung) and ``"apr"`` (``team``,
            ``apr`` — the CUSA ``apr`` rung). Missing -> the rung is skipped, noted.
        season: Override conference and CFP rules for every simulation. By default a ``season`` key
            selects each year's rules, while a ``sim`` key selects current rules.
        return_as_pandas: Return a pandas DataFrame instead of polars.
        rng: Optional numpy generator for coin flips, shared with the simulator when supplied.

    Returns:
        One row per simulation and team with ``games``, ``wins``, ``losses``, ``ties``, ``win_pct``,
        ``pd``, conference records (``conf_*``), ``sov``, ``sos``, ``conf_rank`` (null for independents),
        ``conf_champ``, and optional ``division`` and ``seed``. Read skipped steps from
        ``result.tiebreak_notes`` in polars or ``result.attrs["tiebreak_notes"]`` in pandas.

    Raises:
        ValueError: For missing columns, invalid tiebreaker depth or game type, or duplicate team
            rows in ``teams``, ``rankings`` or any ``tiebreaker_data`` frame.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.cfb import cfb_standings

            games = pl.DataFrame({
                "sim": [2024, 2024], "week": [1, 2],
                "game_type": ["REG", "REG"],
                "home_team": ["A", "B"], "away_team": ["B", "A"],
                "result": [7.0, -3.0], "neutral": [0, 0],
            })
            teams = pl.DataFrame({"team": ["A", "B"], "conference": ["X", "X"]})
            print(cfb_standings(games, teams))

        With an official-registry analytics rating input::

            ratings = pl.DataFrame({"team": ["A", "B"], "rating": [92.1, 88.4]})
            st = cfb_standings(games, teams, tiebreaker_data={"analytics_ratings": ratings})
            print(st.tiebreak_notes)

    See Also:
        * :func:`cfb_games_from_schedule` for the input columns.
        * :func:`cfb_playoff_seeds` for committee rankings and field selection.
        * `nflseedR <https://nflseedr.com>`_ -- the engine this adapts.
        * `cfbfastR <https://cfbfastR.sportsdataverse.org>`_ -- CFB data in R.
    """
    if tiebreaker_depth not in TIEBREAKER_DEPTHS:
        raise ValueError(f"`tiebreaker_depth` must be one of {sorted(TIEBREAKER_DEPTHS)}; got {tiebreaker_depth!r}")
    depth = TIEBREAKER_DEPTHS[tiebreaker_depth]
    season_keyed = "sim" not in list(games.columns) and "season" in list(games.columns)
    st, notes = _conference_standings(
        _validate_games(games), _validate_teams(teams), depth, rng, season, season_keyed, tiebreaker_data
    )
    st = _standings_result(st, playoff_seeds, rankings, season, season_keyed)
    if return_as_pandas:
        pdf = st.to_pandas(use_pyarrow_extension_array=True)
        pdf.attrs["tiebreak_notes"] = notes
        return pdf
    st.tiebreak_notes = notes
    return st


# 2026 CFP automatic qualifiers, matched against cfbfastR/cfbd and short
# spellings (same lists as cfbseedR 0.2.0's cfb_playoff_seeds).
_P4_CONFS = (
    "SEC",
    "Southeastern Conference",
    "Big Ten",
    "Big Ten Conference",
    "ACC",
    "Atlantic Coast Conference",
    "Big 12",
    "Big 12 Conference",
)
_G6_CONFS = (
    "American Athletic",
    "American",
    "American Athletic Conference",
    "American Conference",
    "Conference USA",
    "CUSA",
    "MAC",
    "Mid-American",
    "Mid-American Conference",
    "Mountain West",
    "Mountain West Conference",
    "Pac-12",
    "Pac-12 Conference",
    "Sun Belt",
    "Sun Belt Conference",
)
# Notre Dame by display name or ESPN team id
_NOTRE_DAME = ("Notre Dame", "87")


def _with_playoff_rankings(st: pl.DataFrame, rankings: FrameLike | None) -> pl.DataFrame:
    if rankings is not None:
        raw = _to_polars(rankings)
        on = ["sim", "team"] if "sim" in raw.columns else ["team"]  # a `sim` column = one ranking per simulation
        r = raw.select(
            *([pl.col("sim").cast(pl.Int64)] if "sim" in on else []),
            _team_id(raw, "team"),
            pl.col("rank").cast(pl.Float64).fill_nan(None),
        )
        if r.filter(pl.col("team").is_not_null()).select(on).is_duplicated().any():  # would duplicate standings rows
            raise ValueError("`rankings` contains duplicate team rows")
        if "sim" in on and st.select("sim").unique().join(r, on="sim", how="anti").height:
            raise ValueError("`rankings` has a `sim` column but no rows for some sims; drop it to share one ranking")
        st = st.join(r, on=on, how="left")
    else:
        st = st.with_columns(pl.lit(None, dtype=pl.Float64).alias("rank"))
    return st


def _seed_field(
    standings: pl.DataFrame,
    rankings: FrameLike | None,
    playoff_seeds: int,
    rule_2026: pl.Expr,
    champion_byes: pl.Expr,
    notre_dame_bid: pl.Expr,
) -> pl.DataFrame:
    """Select and seed the field per sim.

    Three bool expressions pick the rules per row: ``rule_2026`` the automatic bids, ``champion_byes``
    (2024) seeds 1 to 4 for the four highest-ranked conference champions instead of straight seeding, and
    ``notre_dame_bid`` (2026 only) a bid for a Notre Dame ranked inside the field.
    """
    st = standings.drop("seed") if "seed" in standings.columns else standings
    # cfbseedR #32: a division other than "fbs" (any case, ends trimmed) is never seeded; null stays eligible.
    not_seedable = None
    if "division" in st.columns:
        fbs = pl.col("division").is_null() | (
            pl.col("division").cast(pl.Utf8).str.strip_chars().str.to_lowercase() == "fbs"
        )
        not_seedable, st = st.filter(~fbs).with_columns(pl.lit(None, dtype=pl.Int64).alias("seed")), st.filter(fbs)
        if st.select("sim").n_unique() < standings.select("sim").n_unique():  # a sim with no FBS team left
            raise ValueError("No team in a sim is seed-eligible: `division` must be FBS (any case) or null.")
    st = _with_playoff_rankings(st, rankings)
    n = pl.lit(playoff_seeds, dtype=pl.Int64)
    is_champ = pl.col("conf_champ") == True  # noqa: E712
    g6_team = pl.col("conference").is_in(_G6_CONFS).fill_null(False)  # null conf -> not G6
    ordered = (
        st.with_columns(pl.col("rank").fill_null(float("inf")))
        .sort(
            ["sim", "rank", "win_pct", "sov", "sos", "pd", "team"],
            descending=[False, False, True, True, True, True, False],
        )
        .with_columns(
            pl.int_range(1, pl.len() + 1).over("sim").alias("_pos"),
            is_champ.cast(pl.Int64).cum_sum().over("sim").alias("_champ_cum"),
            g6_team.cast(pl.Int64).cum_sum().over("sim").alias("_g6_cum"),
        )
        .with_columns(
            pl.when(rule_2026)
            # 2026: P4 champions regardless of rank, the best-ranked G6 team
            # (champion or not), Notre Dame (2026 only) when it ranks inside the field size
            .then(
                (is_champ & pl.col("conference").is_in(_P4_CONFS))
                | (g6_team & (pl.col("_g6_cum") == 1))
                | (
                    notre_dame_bid
                    & pl.col("team").is_in(_NOTRE_DAME)
                    & ((pl.col("rank") if rankings is not None else pl.col("_pos")) <= n)
                )
            )
            # 2024-2025: the 5 highest-ranked conference champions
            .otherwise(is_champ & (pl.col("_champ_cum") <= 5))
            .alias("_auto")
        )
        .with_columns((pl.col("_auto") & (pl.col("_auto").cast(pl.Int64).cum_sum().over("sim") <= n)).alias("_auto"))
        .with_columns(
            (pl.col("_auto") == False).cast(pl.Int64).cum_sum().over("sim").alias("_al_cum"),  # noqa: E712
            pl.col("_auto").cast(pl.Int64).sum().over("sim").alias("_n_auto"),
        )
        .with_columns((pl.col("_auto") | (pl.col("_al_cum") <= n - pl.col("_n_auto"))).alias("_in_field"))
        # straight seeding in ranking order: an automatic qualifier ranked outside
        # the top `playoff_seeds` sits behind every at-large, so it takes the lowest seeds.
        # 2024 only: the four highest-ranked champions take the top four seeds first
        .with_columns(
            (champion_byes & pl.col("_in_field") & is_champ & (pl.col("_champ_cum") <= 4))
            .fill_null(False)
            .cast(pl.Int64)
            .alias("_bye")
        )
        .with_columns(
            pl.when(pl.col("_bye") == 1)
            .then(pl.col("_bye").cum_sum().over("sim"))
            .when(pl.col("_in_field"))
            .then(
                pl.col("_bye").sum().over("sim")
                + (pl.col("_in_field").cast(pl.Int64) - pl.col("_bye")).cum_sum().over("sim")
            )
            .otherwise(None)
            .cast(pl.Int64)
            .alias("seed")
        )
        .drop("rank", "_pos", "_champ_cum", "_g6_cum", "_auto", "_al_cum", "_n_auto", "_in_field", "_bye")
    )
    if not_seedable is not None:
        ordered = pl.concat([ordered, not_seedable])
    return ordered.sort(["sim", "seed"], nulls_last=True)


def _playoff_field_size(season: int | None) -> int:
    """Teams in the CFP: 24 from 2027, else 12 (also the size when no season is known)."""
    return 24 if season is not None and season >= CFB_CFP_24_TEAMS_FROM else 12


def cfb_playoff_seeds(
    standings: FrameLike,
    rankings: FrameLike | None = None,
    playoff_seeds: int | None = None,
    *,
    season: int | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | Any:
    """Assign College Football Playoff seeds (12 teams, 24 from 2027), by season.

    The selection rules are picked by ``season``. The field is seeded straight by ranking order, except in 2024, when the
    four highest-ranked conference champions took seeds 1 to 4 (and the first-round byes):

    * **2027+** (``season >= 2027``): 24 teams. The ACC, Big Ten, Big 12 and SEC champions and the
      highest-ranked team of the six conferences below are in; the other 19 are the highest-ranked teams
      left. Notre Dame has no bid of its own.
    * **2026** (``season=None`` or ``2026``, the current rule): the ACC,
      Big Ten, Big 12 and SEC champions are in regardless of ranking; so is
      the highest-ranked team (champion or not) of the American, Conference
      USA, MAC, Mountain West, Pac-12 and Sun Belt; and Notre Dame (``"Notre Dame"`` or
      ESPN id ``"87"``) when it ranks inside the top ``playoff_seeds``; the
      rest of the field is at-large.
    * **2024-2025** (``season < 2026``): the 5 highest-ranked conference
      champions are guaranteed inclusion, the rest is at-large.

    An automatic qualifier ranked outside the top ``playoff_seeds`` displaces the lowest-ranked at-large team
    and takes the lowest seed (in 2024, unless it is one of the four champions on top).
    Conference names match both cfbd and short spellings (e.g. ``"American
    Athletic"`` / ``"American"``).

    When ``rankings`` is None the ordering falls back to the standings tiebreaker metrics — ``win_pct`` desc,
    then ``sov``, ``sos``, ``pd`` desc, then team name (documented deterministic fallback; a committee ranking
    is the intended input). Notre Dame's "ranked inside the field" test reads its committee ``rank`` when
    ``rankings`` is given, else its position in that ordering.

    Differs from cfbseedR (0.3.0) in two places: it seeds 2024 straight too, and without ``rankings`` cfbseedR gives
    Notre Dame no bid. Both match Notre Dame as ``"Notre Dame"`` or
    ``"87"``, and cfbseedR's ``cfb_standings()`` keys the rule by a ``season``-keyed input as
    :func:`cfb_standings` does here; its ``cfb_simulations()`` takes an explicit ``autobid`` (default
    ``"2026"``) where :func:`sportsdataverse.cfb.cfb_simulations` follows the season. Neither engine reads
    ``postseason_eligible`` when seeding: an ineligible team can still take a bid.

    Called on its own, this function cannot see a season: pass ``season=`` for standings of a pre-2026 season
    (``cfb_standings(..., playoff_seeds=...)`` reads it from ``season``-keyed games instead).

    The CFP has not said where an automatic qualifier ranked below the 24-team field is seeded. The 12-team
    rule is carried over: it takes the lowest seed.

    Args:
        standings: Output of :func:`cfb_standings` (needs ``sim``, ``team``, ``conference``, ``conf_champ``,
            ``win_pct``, ``sov``, ``sos``, ``pd``). An optional ``division`` column (from
            :func:`cfb_standings`' ``teams``) restricts seeding to FBS: a row whose ``division`` is not
            ``"FBS"`` (any case, leading/trailing whitespace ignored) is never seeded; null stays eligible.
        rankings: Optional frame with columns ``team`` and ``rank`` (1 = best). Unranked teams order after
            ranked ones by the fallback. With a ``sim`` column each simulation is seeded from its own
            rows (:func:`sportsdataverse.cfb.cfb_committee_rankings` returns that shape), so every
            simulation needs some; leave the column out to use one ranking for all of them.
        playoff_seeds: Field size. The default (``None``) follows ``season``: 24 from 2027, 12 before it and
            with no season. Automatic qualifiers are capped at this size.
        season: Season whose selection rule applies (default ``None`` = the current, 2026 rule).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        The standings frame with a ``seed`` column (Int64; null outside the
        field, including every non-FBS row), sorted by sim and seed.

    Raises:
        ValueError: If ``rankings`` has duplicate team rows, or a ``sim`` column with no rows for some
            simulation.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.cfb import cfb_standings, cfb_playoff_seeds
            st = cfb_standings(games, teams)
            seeded = cfb_playoff_seeds(st, rankings=ranks_df, playoff_seeds=12)
            print(seeded.filter(pl.col("seed").is_not_null()))

        The 2024-2025 rule (5 highest-ranked champions)::

            seeded = cfb_playoff_seeds(st, rankings=ranks_df, season=2025)

        The 24-team field of 2027::

            seeded = cfb_playoff_seeds(st, rankings=ranks_df, season=2027)

    See Also:
        * `cfbseedR <https://cfbseedR.sportsdataverse.org>`_ -- the R port (``autobid``).
        * `nflseedR <https://nflseedr.com>`_ -- NFL seeding equivalent.
    """
    rule_2026 = pl.lit(season is None or season >= CFB_CFP_AUTOBID_2026_FROM)
    champion_byes = pl.lit(season is not None and season <= CFB_CFP_CHAMPION_BYES_THROUGH)
    notre_dame_bid = pl.lit(season is None or season < CFB_CFP_24_TEAMS_FROM)
    size = _playoff_field_size(season) if playoff_seeds is None else playoff_seeds
    ordered = _seed_field(_to_polars(standings), rankings, size, rule_2026, champion_byes, notre_dame_bid)
    return ordered.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else ordered


def cfb_games_from_schedule(schedule: FrameLike, *, return_as_pandas: bool = False) -> pl.DataFrame | Any:
    """Map a ``load_cfb_schedule()`` frame into the seedr engine ``games`` schema.

    Derives ``game_type`` heuristically: games whose ``notes`` mention a
    championship (but not the CFP / national championship) are
    ``CONF_CHAMP``; otherwise ``season_type == "regular"`` maps to ``REG``
    and everything else to ``POST``. ``result`` is the home margin
    (``home_points - away_points``; null when either score is missing),
    ``neutral`` comes from ``neutral_site`` and ``conf_game`` from
    ``conference_game`` (null when the schedule has no such column).

    Args:
        schedule: Output of :func:`sportsdataverse.cfb.load_cfb_schedule`
            (needs ``season``, ``week``, ``season_type``, ``home_team``,
            ``away_team``, ``home_points``, ``away_points``, ``neutral_site``
            and optionally ``notes`` and ``conference_game``).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A polars (or pandas) DataFrame with columns ``season``, ``week``,
        ``game_type``, ``home_team``, ``away_team``, ``result``, ``neutral``,
        ``home_points``, ``away_points``, ``conf_game`` — the
        :func:`cfb_standings` / :func:`cfb_simulations` input schema. The
        per-game points columns feed the SEC ``capped_scoring_margin``
        official tiebreaker rung (see :data:`CONFERENCE_TIEBREAKERS`);
        :func:`cfb_standings` skips that rung when they're absent, so passing
        this frame straight through is always safe.

    Example:
        Loader to standings pipeline::

            import polars as pl
            from sportsdataverse.cfb import (
                load_cfb_schedule, cfb_games_from_schedule, cfb_standings,
            )

            sched = load_cfb_schedule(seasons=2024)
            games = cfb_games_from_schedule(sched)
            teams = (
                sched.select(team=pl.col("home_team"), conference=pl.col("home_conference"))
                .vstack(sched.select(team=pl.col("away_team"), conference=pl.col("away_conference")))
                .unique(subset=["team"], keep="first")
            )
            st = cfb_standings(games, teams)
            print(st.head())

    See Also:
        * `cfbfastR <https://cfbfastR.sportsdataverse.org>`_ -- same schedule shape in R.
        * `nflseedR <https://nflseedr.com>`_ -- the engine this feeds.
    """
    s = _to_polars(schedule)
    notes = pl.col("notes").cast(pl.Utf8) if "notes" in s.columns else pl.lit(None, dtype=pl.Utf8)
    is_conf_champ = (
        notes.str.contains("(?i)championship").fill_null(False)
        & ~notes.str.contains("(?i)college football playoff").fill_null(False)
        & ~notes.str.contains("(?i)national championship").fill_null(False)
    )
    out = s.select(
        pl.col("season").cast(pl.Int64),
        pl.col("week").cast(pl.Int64),
        pl.when(is_conf_champ)
        .then(pl.lit("CONF_CHAMP"))
        .when(pl.col("season_type").cast(pl.Utf8).str.to_lowercase() == "regular")
        .then(pl.lit("REG"))
        .otherwise(pl.lit("POST"))
        .alias("game_type"),
        pl.col("home_team").cast(pl.Utf8),
        pl.col("away_team").cast(pl.Utf8),
        (pl.col("home_points").cast(pl.Float64) - pl.col("away_points").cast(pl.Float64)).alias("result"),
        pl.col("neutral_site").cast(pl.Int64).fill_null(0).alias("neutral"),
        pl.col("home_points").cast(pl.Float64),
        pl.col("away_points").cast(pl.Float64),
        (pl.col("conference_game") if "conference_game" in s.columns else pl.lit(None))
        .cast(pl.Boolean)
        .alias("conf_game"),
    )
    return out.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else out
