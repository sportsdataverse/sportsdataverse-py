"""Turn the remodel's seasons into what the joint fit reads: who is who, class years, conferences and looks."""

from __future__ import annotations

from collections.abc import Mapping

import numpy as np
import polars as pl

from tools.models.cbb_joint_impact.model import Look, Year, season_sums, team_members, teammates
from tools.models.cbb_rating_remodel.inputs import Array, Flags, Ints, Stints
from tools.models.cbb_rating_remodel.model import BOX_FEATURES, HEIGHT, MINUTES, Fit
from tools.models.cbb_rating_remodel.walk import Walked

#: The box score's two readings, as features of the remodel's starting values: with a player's share of the team's
#: minutes and without. Nothing in either comes from an earlier season or from the lineups.
READINGS: dict[str, tuple[str, ...]] = {
    "box": (*BOX_FEATURES, *HEIGHT),
    "box_minutes": (*BOX_FEATURES, *HEIGHT, *MINUTES),
}
CLASSES = {"Fr.": 1, "So.": 2, "Jr.": 3, "Sr.": 4}


def class_years(roster: pl.DataFrame, links: pl.DataFrame, people: np.ndarray) -> Ints:
    """1 (freshman) to 4 (senior, graduate) for ``people``, 0 when no roster says.

    Args:
        roster: ``player_id, class``, one season.
        links: ``player_id, person_id``, the same season.
        people: person ids.
    """
    listed = (
        roster.select(
            pl.col("player_id").cast(pl.Utf8),
            pl.col("class").replace_strict(CLASSES, default=None, return_dtype=pl.Int64).alias("class_year"),
        )
        .drop_nulls()
        .join(links, on="player_id", how="inner")
        .group_by("person_id")
        .agg(pl.col("class_year").max())
    )
    found = pl.DataFrame({"person_id": people}).join(listed, on="person_id", how="left", maintain_order="left")
    out: Ints = found["class_year"].fill_null(0).to_numpy().astype(np.int64)
    return out


def conferences(possessions: pl.DataFrame, schedule: pl.DataFrame) -> dict[str, int]:
    """Every team's conference in one season: the one ESPN lists it under in most of its games.

    Args:
        possessions: ``contest_id, home, away, espn_game_id``.
        schedule: ``game_id, home_conference_id, away_conference_id``.
    """
    games = possessions.select("contest_id", "home", "away", pl.col("espn_game_id").cast(pl.Utf8)).unique("contest_id")
    listed = schedule.select(
        pl.col("game_id").cast(pl.Int64).cast(pl.Utf8).alias("espn_game_id"),
        pl.col("home_conference_id").cast(pl.Int64).alias("home_in"),
        pl.col("away_conference_id").cast(pl.Int64).alias("away_in"),
    ).unique("espn_game_id", keep="first", maintain_order=True)
    both = games.join(listed, on="espn_game_id", how="inner")
    sides = [
        both.select(pl.col(t).cast(pl.Utf8).alias("team"), pl.col(c).alias("conference"))
        for t, c in (("home", "home_in"), ("away", "away_in"))
    ]
    most = (
        pl.concat(sides)
        .drop_nulls()
        .group_by("team", "conference")
        .len()
        .sort("team", "len", "conference", descending=[False, True, False])
        .unique("team", keep="first", maintain_order=True)
    )
    return dict(zip(most["team"].to_list(), most["conference"].to_list(), strict=True))


def _look(s: Stints, fit: Fit, members: Ints, *, early: bool) -> Look:
    rows: Flags = s.early if early else np.ones(len(s.n), dtype=bool)
    sums = season_sums(s, rows, members, early=early)
    fifth = np.stack([fit.team.o, fit.team.d])[:, s.team] / 5.0
    reading = np.where(fit.minutes > 0, np.stack([fit.start_o, fit.start_d]) - fifth, np.nan)
    return Look(sums, sums.gram.diagonal()[: 2 * len(s.people)].reshape(2, -1), fifth, reading)


def _strength(before: Array, teams: Ints, conference: Ints) -> tuple[Array, Array]:
    """Every team's carried rating less its conference's average, and that average: 2 x ``teams`` each.

    A team without an earlier rating stands at its conference's average, a conference without one at the country's.
    """
    own = before[:, teams]
    known = np.isfinite(own[0])
    country = own[:, known].mean(axis=1) if known.any() else np.zeros(2)
    size = int(conference.max()) + 1
    count = np.bincount(conference[known], minlength=size)
    average = np.stack(
        [
            np.where(count > 0, np.bincount(conference[known], own[i, known], size) / np.maximum(count, 1), country[i])
            for i in (0, 1)
        ]
    )[:, conference]
    return np.where(known, own - average, 0.0), average


def years(
    seasons: Mapping[int, Stints],
    read: Mapping[int, Walked],
    classes: Mapping[int, Ints],
    conference_of: Mapping[int, Mapping[str, int]],
    team_carry: float,
) -> tuple[dict[int, Year], np.ndarray]:
    """Every season for :func:`model.run`, and the person ids in the order of their numbers.

    Args:
        seasons: consecutive seasons.
        read: the box score's readings: ``cbb_rating_remodel.walk.walk`` with one of :data:`READINGS`.
        classes: :func:`class_years` by season.
        conference_of: :func:`conferences` by season.
        team_carry: share of last season's team rating a team starts at.
    """
    people = np.unique(np.concatenate([s.people for s in seasons.values()]))
    names = sorted({t for s in seasons.values() for t in s.teams})
    number = {t: i for i, t in enumerate(names)}
    before: Array = np.full((2, len(names)), np.nan)
    slot: Ints = np.full(len(people), -1, dtype=np.int64)  #: where everyone stood in last season's members
    most = 1
    out: dict[int, Year] = {}
    for season in sorted(seasons):
        s = seasons[season]
        teams = np.array([number[t] for t in s.teams], dtype=np.int64)
        listed = [conference_of[season].get(t, -1) for t in s.teams]
        conference = np.unique(listed, return_inverse=True)[1]
        strength, average = _strength(before, teams, conference)
        now = np.nan_to_num(before)
        now[:, teams] = strength + average
        members, walked = team_members(s), read[season]
        looks = {"end": _look(s, walked.end, members, early=False)}
        if walked.feb is not None:
            looks["feb"] = _look(s, walked.feb, members, early=True)
        who: Ints = np.asarray(np.searchsorted(people, s.people))
        out[season] = Year(
            season=season,
            who=who,
            team=teams[s.team],
            members=members,
            class_year=classes[season],
            freshman=s.freshman,
            strength=strength[:, s.team],
            conference=average[:, s.team],
            before=now,
            looks=looks,
            pairs=teammates(members, slot[who], most),
        )
        slot[:], most = -1, members.shape[1]
        slot[who[members[members >= 0]]] = np.flatnonzero(members.ravel() >= 0)
        before[:, teams] = team_carry * np.stack([walked.end.team.o, walked.end.team.d])
    return out, people
