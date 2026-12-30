"""On-ice line/pair ratings -- summed-member RAPM + observed on-ice xG (Decision D4).

Reuses ``build_stints`` + ``nhl_skater_rapm`` (Phase 3) rather than fitting a second,
standalone ridge with unit-level indicators: unit indicators are collinear with their
member indicators, so a second ridge would be degenerate (Decision D4 in the design
spec). A unit's ``unit_value`` is an empirical-Bayes shrinkage blend of its members'
summed skater-RAPM toward the team mean, weighted by the unit's time-on-ice-together.
Everything is read at 5v5 unless ``strength_states`` says otherwise.

With ``players`` a unit is a real one: the three forwards, or the two defencemen, of a side on the ice, credited
with everything that happened while they were on (the definition of ``nhl_line_games`` and of MoneyPuck's lines).
Without it nobody's position is known, so a unit is any three (or two) of the skaters on the ice, defencemen among
them, and each stint's xG is split evenly over those combinations.
"""

from __future__ import annotations

from itertools import combinations
from math import comb
from typing import TYPE_CHECKING

import polars as pl

from sportsdataverse.nhl._impact_xg import score_shots, shot_model
from sportsdataverse.nhl._skater_positions import _with_unlisted
from sportsdataverse.nhl.nhl_player_impact_constants import get_constants
from sportsdataverse.nhl.nhl_rapm import build_stints, nhl_skater_rapm
from sportsdataverse.nhl.nhl_shot_value import _positions

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["nhl_unit_ratings"]

_UNIT_SCHEMA = {
    "team": pl.Utf8,
    "unit_ids": pl.Utf8,
    "unit_players": pl.Utf8,
    "toi_minutes": pl.Float64,
    "on_ice_xgf": pl.Float64,
    "on_ice_xga": pl.Float64,
    "on_ice_xgf_pct": pl.Float64,
    "summed_rapm": pl.Float64,
    "unit_value": pl.Float64,
}

# Empirical-Bayes shrinkage constant (minutes) -- a unit with `toi_minutes == K` gets
# blended 50/50 with the team mean; more TOI-together shrinks less. Chosen as a round
# number in the same order of magnitude as a full-season top-line's TOI-together
# (fitting this from data is a documented follow-up, not yet backed by a `dev/` script).
_SHRINKAGE_K_MINUTES = 30.0

# A line is rated on 5v5 play. Members' all-situations RAPM carries their power-play time: rated on half
# of a season's games and scored on the other half (trios with 60+ 5v5 minutes in both), summed 5v5 RAPM
# correlates .25 (2024-25, 1,526 trios) and .27 (2025-26, 1,351) with the trio's 5v5 xG difference per 60,
# summed all-situations RAPM .11 and .17.
_EVEN = ["5v5"]


def _team_label_map(scored: pl.DataFrame) -> dict[int, tuple[str, str]]:
    if scored.height == 0 or "home_abbr" not in scored.columns:
        return {}
    game_teams = (
        scored.filter(pl.col("home_abbr").is_not_null())
        .group_by("game_id")
        .agg(home_abbr=pl.col("home_abbr").first(), away_abbr=pl.col("away_abbr").first())
    )
    return {row["game_id"]: (row["home_abbr"], row["away_abbr"]) for row in game_teams.to_dicts()}


def _last_names(players: pl.DataFrame) -> dict[int, str]:
    """The last name of each player, from ``last_name`` or the end of ``full_name``; empty without either."""
    if "last_name" in players.columns:
        name = pl.col("last_name")
    elif "full_name" in players.columns:
        name = pl.col("full_name").str.split(" ").list.slice(1).list.join(" ")
    else:
        return {}
    known = players.select(pl.col("player_id").cast(pl.Int64), name=name).drop_nulls()
    return dict(known.unique("player_id", keep="last", maintain_order=True).iter_rows())


def _even_fives(stints: pl.DataFrame) -> list[tuple[list[int], float]]:
    """Each side's skaters in every stint and its seconds at 5v5: 0 at any other strength."""
    even = pl.col("strength_state") == "5v5"
    sides = [
        stints.select(ids=c, seconds=pl.when(even).then("duration").otherwise(0)) for c in ("home_ids", "away_ids")
    ]
    return [(ids or [], float(seconds)) for ids, seconds in pl.concat(sides).iter_rows()]


def _aggregate_units(
    stints: pl.DataFrame, team_labels: dict[int, tuple[str, str]], place: dict[int, str] | None, size: int, want: str
) -> dict[tuple[str, tuple[int, ...]], dict[str, float]]:
    """Accumulate each side once per stint and divide credit among its valid combinations."""
    agg: dict[tuple[str, tuple[int, ...]], dict[str, float]] = {}
    for rec in stints.to_dicts():
        home_abbr, away_abbr = team_labels.get(rec["game_id"], ("home", "away"))
        duration = rec["duration"]
        if duration <= 0:
            continue
        for side_ids_col, xgf_key, xga_key, team_label in (
            ("home_ids", "xgf_home", "xgf_away", home_abbr),
            ("away_ids", "xgf_away", "xgf_home", away_abbr),
        ):
            ids = sorted({pid for pid in rec[side_ids_col] or [] if pid is not None})
            if place is not None:  # exactly three forwards, or two defencemen: four forwards are no line
                ids = [i for i in ids if place[i] == want]
                if len(ids) > size:
                    continue
            if len(ids) < size:
                continue
            xgf = float(rec[xgf_key] or 0.0)
            xga = float(rec[xga_key] or 0.0)
            n_combos = comb(len(ids), size)
            for combo in combinations(ids, size):
                key = (team_label, combo)
                slot = agg.setdefault(key, {"toi": 0.0, "xgf": 0.0, "xga": 0.0})
                # Without positions, split credit evenly across every combo active in the same stint so
                # a 5-skater group's xG isn't multiply-counted across its C(5,size) subsets.
                slot["toi"] += duration
                slot["xgf"] += xgf / n_combos
                slot["xga"] += xga / n_combos
    return agg


def _unit_rows(
    agg: dict[tuple[str, tuple[int, ...]], dict[str, float]],
    names: dict[int, str],
    rapm: pl.DataFrame,
    min_toi: float,
) -> list[dict[str, object]]:
    """Report each qualifying combination using all of its accumulated minutes."""
    rapm_map = dict(zip(rapm["player_id"].to_list(), rapm["xg_rapm"].to_list(), strict=True))

    rows = []
    for (team, combo), slot in agg.items():
        toi_minutes = slot["toi"] / 60.0
        if toi_minutes < min_toi:
            continue
        summed_rapm = sum(rapm_map.get(pid, 0.0) for pid in combo)
        denom = slot["xgf"] + slot["xga"]
        xgf_pct = slot["xgf"] / denom if denom > 0 else 0.5
        rows.append(
            {
                "team": team,
                "unit_ids": "-".join(str(p) for p in combo),
                "unit_players": "-".join(names.get(p, str(p)) for p in combo),
                "toi_minutes": toi_minutes,
                "on_ice_xgf": slot["xgf"],
                "on_ice_xga": slot["xga"],
                "on_ice_xgf_pct": xgf_pct,
                "summed_rapm": summed_rapm,
            }
        )
    return rows


def _shrink_units(rows: list[dict[str, object]]) -> pl.DataFrame:
    out = pl.DataFrame(rows)
    team_mean = out.group_by("team", maintain_order=True).agg(team_mean_rapm=pl.col("summed_rapm").mean())
    out = out.join(team_mean, on="team", how="left")
    shrink_w = pl.col("toi_minutes") / (pl.col("toi_minutes") + _SHRINKAGE_K_MINUTES)
    out = out.with_columns(
        unit_value=(shrink_w * pl.col("summed_rapm") + (1 - shrink_w) * pl.col("team_mean_rapm"))
    ).drop("team_mean_rapm")
    # team + unit_ids break unit_value ties so the output is reproducible
    return out.select(list(_UNIT_SCHEMA.keys())).sort(
        ["unit_value", "team", "unit_ids"], descending=[True, False, False]
    )


def nhl_unit_ratings(
    pbp: pl.DataFrame,
    shifts: pl.DataFrame,
    *,
    model_dir: str | None = None,
    league: str = "nhl",
    unit_type: str = "forward_line",
    min_toi: float = 20.0,
    return_as_pandas: bool = False,
    xg_scored: bool = False,
    xg_model: str | None = None,
    players: pl.DataFrame | None = None,
    strength_states: list[str] | None = _EVEN,
    _stints: pl.DataFrame | None = None,
    _rapm: pl.DataFrame | None = None,
) -> pl.DataFrame | pd.DataFrame:
    """Forward lines and defence pairs: observed xGF/xGA + shrinkage-blended summed RAPM.

    Args:
        pbp: a ``load_nhl_pbp_full``-shaped frame.
        shifts: a ``load_nhl_shifts``-shaped frame.
        model_dir: local models for the scorer ``xg_model`` names.
        league: ``"nhl"`` or ``"pwhl"``.
        unit_type: ``"forward_line"`` (three skaters) or ``"defense_pair"`` (two).
        min_toi: minimum minutes-together for a unit to be reported.
        return_as_pandas: return a pandas DataFrame instead of polars.
        xg_scored: ``pbp`` already carries the shot ``xg`` to use (another league's own xG
            model); skip re-scoring with the NHL boosters, which would replace it.
        xg_model: ``"v1"`` scores with ``nhl_xg``; ``"v2"`` (NHL only) with ``nhl_shot_quality``.
            ``None`` is ``"v2"`` for the NHL and ``"v1"`` for the PWHL. With ``xg_scored=True`` it names the model
            the ``xg`` came from, and ``None`` reads it off ``pbp``: ``"v2"`` when ``nhl_shot_quality`` scored it.
        players: ``load_nhl_rosters``-shaped. Pass it: with the positions a unit is the three
            forwards or the two defencemen on the ice, with their names and the whole xG. Without
            it a unit is any three (or two) skaters, and each stint's xG is split over all of them.
            A skater it leaves out is placed by who they played with at 5v5, with a warning that names them.
            The ``"v2"`` model also reads the shooters' positions and shooting sides from it.
        strength_states: the ``strength_state`` values a unit's time, xG and members' RAPM are read
            from; ``None`` uses every state (a power-play trio then outranks the best 5v5 line).
        _stints: ``build_stints`` output to reuse (not part of the public contract).
        _rapm: ``nhl_skater_rapm`` output to reuse with ``_stints``; it must come from the same
            ``strength_states`` (not part of the public contract).

    Returns:
        polars.DataFrame: ``team:Utf8, unit_ids:Utf8 (sorted "id-id-id"),
        unit_players:Utf8 (last names in that order when ``players`` has them, else the ids), toi_minutes:Float64, on_ice_xgf:Float64, on_ice_xga:Float64,
        on_ice_xgf_pct:Float64, summed_rapm:Float64, unit_value:Float64``, at 5v5 unless
        ``strength_states`` says otherwise. Empty input returns a zero-row frame with this schema.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.nhl.nhl_unit_ratings import nhl_unit_ratings
            pbp = pl.read_parquet("tests/fixtures/nhl_player_impact/pbp_sample.parquet")
            shifts = pl.read_parquet("tests/fixtures/nhl_player_impact/shifts_sample.parquet")
            units = nhl_unit_ratings(pbp, shifts, model_dir="tests/fixtures/nhl_player_impact/xg_v2_models")
            print(units.sort("unit_value", descending=True).head(10))

        A season's real lines::

            from sportsdataverse.nhl import load_nhl_pbp_full, load_nhl_rosters, load_nhl_shifts
            lines = nhl_unit_ratings(load_nhl_pbp_full([2026]), load_nhl_shifts([2026]), players=load_nhl_rosters([2026]))
    """
    xg_model = shot_model(pbp, league=league, xg_scored=xg_scored, xg_model=xg_model)
    get_constants(league, xg_model)  # an unknown league or model is an error on an empty frame too
    size, want = (3, "F") if unit_type == "forward_line" else (2, "D")
    place = None if players is None else dict(_positions(players).iter_rows())
    names = {} if players is None else _last_names(players)

    if _stints is None:
        if pbp.height == 0 or shifts.height == 0:
            return pl.DataFrame(schema=_UNIT_SCHEMA)
        pbp = score_shots(
            pbp, xg_scored=xg_scored, xg_model=xg_model, players=players, model_dir=model_dir, league=league
        )
        _stints = build_stints(shifts, pbp)
    team_labels = _team_label_map(pbp)
    rapm = _rapm
    if rapm is None:
        rapm = nhl_skater_rapm(
            pbp, shifts, league=league, strength_states=strength_states, xg_model=xg_model, _stints=_stints
        )
    stints = _stints
    if strength_states is not None:
        stints = stints.filter(pl.col("strength_state").is_in(strength_states))

    if stints.height == 0 or rapm.height == 0:
        return pl.DataFrame(schema=_UNIT_SCHEMA)
    if place is not None:
        place = _with_unlisted(place, _even_fives(_stints), "nhl_unit_ratings")

    agg = _aggregate_units(stints, team_labels, place, size, want)

    rows = _unit_rows(agg, names, rapm, min_toi)
    if not rows:
        return pl.DataFrame(schema=_UNIT_SCHEMA)

    out = _shrink_units(rows)
    return out.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else out
