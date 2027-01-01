"""What the remodel has to beat, on the same possessions and the same player links: the two published recipes."""

from __future__ import annotations

import importlib.util
from dataclasses import dataclass, replace
from pathlib import Path

import numpy as np
import polars as pl

from sportsdataverse.mbb.mbb_ncaa_rapm_league import solve_rapm_league, stack_seasons
from tools.models.cbb_blended_rating import fit as blended
from tools.models.cbb_blended_rating.data import Season, split
from tools.models.cbb_blended_rating.model import Constants, Rating, blend
from tools.models.cbb_rating_remodel.inputs import Flags, Stints, cutoff
from tools.models.cbb_rating_remodel.model import Fit, Team
from tools.models.cbb_rating_remodel.walk import Walked

#: The published on-court rating: three seasons, each one back at this weight.
SEASON_WEIGHT = {"mens": 0.5, "womens": 0.75}


def as_fit(rating: Rating, team: pl.DataFrame, s: Stints) -> Fit:
    """A published-style rating in the remodel's shape, so that one scorer serves both."""
    people = pl.DataFrame({"person_id": s.people}).join(
        rating.players, on="person_id", how="left", maintain_order="left"
    )
    teams = pl.DataFrame({"team": s.teams}).join(team, on="team", how="left", maintain_order="left")
    o, d = (people[c].fill_null(float("nan")).to_numpy().astype(np.float64).copy() for c in ("orapm", "drapm"))
    team_o, team_d = (teams[c].fill_null(0.0).to_numpy().astype(np.float64) for c in ("team_o", "team_d"))
    nothing = np.zeros(len(o))
    known = Team(team_o, team_d, rating.intercept, rating.hca)
    return Fit(o, d, nothing, nothing, rating.intercept, rating.hca, known, s, nothing, home_everywhere=True)


def published_blend(
    seasons: dict[int, Season], arrays: dict[int, Stints], k: Constants, targets: list[int]
) -> dict[int, Walked]:
    """The published blended rating with its committed constants, as of February 1 and at every season's end."""
    looks, finals = blended.walk(seasons, k, k.starting, targets)
    out, last = {}, None
    for y in sorted(seasons):
        team, _, _ = blended.team_rating(seasons[y].stints, k, last)
        last = team
        feb = None
        if y in looks:
            look = looks[y]
            feb = as_fit(blend(look.seen, look.features, look.team, k.starting, k), look.team, arrays[y])
        out[y] = Walked(feb, as_fit(finals[y], team, arrays[y]))
    return out


@dataclass
class _Producer:
    """The box prior module of the repository that publishes the three-season rating."""

    folder: Path

    def __post_init__(self) -> None:
        path = self.folder / "rapm_box_prior.py"
        spec = importlib.util.spec_from_file_location("rapm_box_prior", path)
        if spec is None or spec.loader is None:
            raise SystemExit(f"{path} is not a module")
        self.module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.module)


def three_season_rapm(
    seasons: dict[int, Season],
    arrays: dict[int, Stints],
    boxes: dict[int, pl.DataFrame],
    careers: pl.DataFrame,
    teams: dict[int, Walked],
    producer: Path,
    league: str,
    targets: list[int],
) -> dict[int, Walked]:
    """Three seasons of possessions with a box score prior, by the producer's own module (``ops/rapm_box_prior.py``).

    Args:
        seasons: consecutive seasons; each target needs the one before it.
        arrays: the same seasons as arrays.
        boxes: each season's whole ``player_box`` release.
        careers: ``season, player_id, person_id``.
        teams: any version's ratings, for the team ratings this recipe doesn't have. A season without a rating as of
            February 1 there gets none here.
        producer: the ``ops`` folder of a checkout of ``ncaa-mbb-hoops-data`` (one module for both leagues).
        league: ``"mens"`` or ``"womens"``.
        targets: the seasons wanted.
    """
    prior = _Producer(producer).module
    weight, shrink = SEASON_WEIGHT[league], prior.SHRINK_K["wbb" if league == "womens" else "mbb"]
    first = min(seasons)

    def box(y: int, *, early: bool) -> pl.DataFrame:
        rows = boxes[y]
        if early:
            rows = rows.filter(pl.col("game_date").str.to_date("%m/%d/%Y") <= cutoff(y))
        links = careers.filter(pl.col("season") == y).select("player_id", "person_id")
        out: pl.DataFrame = prior.box_features(prior.person_box(rows, links))
        return out

    alone: dict[int, pl.DataFrame] = {}
    whole: dict[int, pl.DataFrame] = {}
    for y in range(max(first, min(targets) - 3), max(targets)):
        fitted, _ = solve_rapm_league(seasons[y].stints, compute_se=False)
        assert isinstance(fitted, pl.DataFrame)
        alone[y], whole[y] = fitted, box(y, early=False)

    out = {}
    for y in targets:
        spm = prior.fit_spm({b: (whole[b], alone[b]) for b in range(max(first, y - 3), y)})
        fits: list[Fit | None] = []
        for early in (True, False):
            known = teams[y].feb if early else teams[y].end
            if known is None:
                fits.append(None)
                continue
            now = (split(seasons[y], cutoff(y))[0] if early else seasons[y]).stints
            window = {b: seasons[b].stints for b in range(max(first, y - 2), y)}
            floor = pl.concat(
                [
                    now.select(pl.col(c).alias("player_id"), "n_poss").explode("player_id", empty_as_null=False)
                    for c in ("off_ids", "def_ids")
                ]
            )
            seen = floor.group_by("player_id").agg(pl.col("n_poss").sum().alias("poss"))
            mean = prior.spm_prior(spm, box(y, early=early), seen, shrink)
            fitted, info = solve_rapm_league(
                stack_seasons({**window, y: now}, y, weight), prior_mean=mean, compute_se=False
            )
            assert isinstance(fitted, pl.DataFrame)
            rating = Rating(fitted.rename({"player_id": "person_id"}), info["intercept"], info["hca"])
            rows = arrays[y].early if early else np.ones(len(arrays[y].n), dtype=bool)
            fits.append(_with(rating, known.team, arrays[y], rows))
        assert fits[1] is not None
        out[y] = Walked(fits[0], fits[1])
    return out


def _with(rating: Rating, team: Team, s: Stints, rows: Flags) -> Fit:
    """``as_fit`` for a recipe without team ratings, which borrows ``team``.

    The borrowed ratings are moved to this recipe's own zero: over ``rows`` (the games it has seen), the average team
    is worth what the average lineup is. Someone it has not seen counts as a fifth of his team.
    """
    fit = as_fit(rating, pl.DataFrame({"team": s.teams, "team_o": team.o, "team_d": team.d}), s)
    moved = []
    for value, mine, ids, side in ((fit.o, fit.team.o, s.off, s.off_team), (fit.d, fit.team.d, s.dfn, s.def_team)):
        rated = value[ids[rows]]
        weight = np.where(np.isnan(rated), 0.0, s.n[rows][:, None])
        lineup = 5.0 * np.average(np.nan_to_num(rated), weights=weight)
        moved.append(mine + lineup - np.average(mine[side[rows]], weights=s.n[rows]))
    fit.team = replace(fit.team, o=moved[0], d=moved[1])
    unseen = np.isnan(fit.o)
    fit.o[unseen], fit.d[unseen] = (v[s.team[unseen]] / 5.0 for v in moved)
    return fit
