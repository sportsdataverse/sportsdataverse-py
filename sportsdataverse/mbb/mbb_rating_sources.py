"""Where the college ratings get a season's games when ESPN's team box does not cover them.

ESPN has a women's team box for only 13% to 33% of the 2009-2016 games, and none for any 2016-17
Eastern Washington men's game. Two other released sources fill those seasons:

* the ``ncaa_{mbb,wbb}_team_box`` files, team lines from stats.ncaa.org play-by-play
  (:func:`fill_from_ncaa_box`), for the seasons in :data:`NCAA_BOX_SEASONS`;
* the schedule's final scores, for the seasons in
  :data:`SCORE_ONLY_SEASONS`, which no released box covers.

Only games between two Division I teams are added, so a season keeps its Division I field.
"""

from __future__ import annotations

from collections import Counter

import polars as pl

from sportsdataverse._common import SeasonListLoader as _SeasonListLoader
from sportsdataverse._common.ratings import id_text
from sportsdataverse._temporal import as_date
from sportsdataverse.errors import InsufficientInputError

# Seasons whose games come from the NCAA box where ESPN has none. Widening this changes published ratings at
# their next rebuild. Women's 2017 on: ESPN boxes all but about 5% of finals, and those are mostly
# against teams outside Division I.
NCAA_BOX_SEASONS: dict[str, frozenset[int]] = {
    "mens": frozenset({2017}),
    "womens": frozenset(range(2011, 2017)),
}
# Seasons in which the NCAA box also replaces ESPN's. In 2011-2013 ESPN leaves team rebounds out of
# offensive_rebounds (2.1 fewer a team than the NCAA count; its total_rebounds equals the NCAA total in 98-99%
# of rows) and files 0.4 fewer turnovers, so a season mixing the two would mix two possession counts. From 2014
# the two agree in 98-99% of rows.
NCAA_BOX_FIRST: dict[str, frozenset[int]] = {"mens": frozenset(), "womens": frozenset({2011, 2012, 2013})}
# Seasons rated from final scores alone: no NCAA box before 2010, and the 2010 file holds real numbers for 109 of
# its 5,398 games. The rating is the scoring margin at a constant pace, so these seasons have no tempo and no
# offense/defense split.
SCORE_ONLY_SEASONS: dict[str, frozenset[int]] = {"mens": frozenset(), "womens": frozenset({2009, 2010})}

# Possessions per team-game of the pace prior, for a season rated from final scores. The published 2004-2008 women's
# win probabilities were built on it, so it stays put when LeagueConstants.avg_tempo moves; it only scales
# those seasons' ratings.
PACE_PRIOR_POSS = 71.8212

# LIU merged its two athletic programs in 2019. ESPN's older schedules carry the Brooklyn id, the NCAA crosswalk today's.
_TEAM_ID_ALIASES = {"2341": "112358"}

# A team ESPN's schedule gives no conference is Division I with this many games against teams it does give one.
# ESPN has none for Texas A&M-Corpus Christi's women through 2012: 29, 35 and 29 such games in 2009, 2010 and
# 2012. No other team without a conference has more than 7 in women's 2009-2016 or men's 2017.
_MIN_D1_GAMES = 20

_STATS = {
    "fga": "field_goals_attempted",
    "orb": "offensive_rebounds",
    "to": "turnovers",
    "fta": "free_throws_attempted",
}


def division_one_games(raw_schedule: pl.DataFrame) -> pl.DataFrame:
    """The rows of an ESPN schedule release whose two teams are both Division I that season."""
    from sportsdataverse.mbb.mbb_college_season import college_teams, normalize_college_schedule

    if raw_schedule.is_empty():
        return raw_schedule
    known = set(college_teams(normalize_college_schedule(raw_schedule)).select("season", "team_id").iter_rows())
    games = raw_schedule.select(
        "game_id",
        pl.col("season").cast(pl.Int64),
        id_text(raw_schedule, "home_id"),
        id_text(raw_schedule, "away_id"),
    )
    keys = games.drop("game_id").rows()
    against = Counter(
        team
        for s, h, a in games.unique("game_id").drop("game_id").iter_rows()
        for team, opponent in (((s, h), (s, a)), ((s, a), (s, h)))
        if team not in known and opponent in known
    )
    known |= {team for team, count in against.items() if count >= _MIN_D1_GAMES}
    both = [(s, h) in known and (s, a) in known for s, h, a in keys]
    return raw_schedule.filter(pl.Series(both, dtype=pl.Boolean))


def _final_sides(raw_schedule: pl.DataFrame) -> pl.DataFrame:
    """Two rows per finished game (never a tie): the team, its opponent and the final score from its side."""
    done = raw_schedule.filter(
        (pl.col("status_type_completed").cast(pl.Boolean) == True)
        & (pl.col("home_score").cast(pl.Float64) != pl.col("away_score").cast(pl.Float64))
    ).unique("game_id", keep="first", maintain_order=True)
    return pl.concat(
        done.select(
            id_text(done, "game_id"),
            pl.col("season").cast(pl.Int64),
            as_date(pl.col("game_date")).alias("date"),
            id_text(done, f"{us}_id").alias("team_id"),
            id_text(done, f"{them}_id").replace(_TEAM_ID_ALIASES).alias("opp_key"),
            pl.col(f"{us}_score").cast(pl.Float64).alias("pts"),
            pl.col(f"{them}_score").cast(pl.Float64).alias("d_pts"),
        )
        for us, them in (("home", "away"), ("away", "home"))
    ).with_columns(pl.col("team_id").replace(_TEAM_ID_ALIASES).alias("team_key"))


def ncaa_box_rows(raw_schedule: pl.DataFrame, ncaa_box: pl.DataFrame, ncaa_schedule: pl.DataFrame) -> pl.DataFrame:
    """The NCAA team lines of the ESPN finals they match, under ESPN's ids and column names.

    A game matches when a team has the same final score on both sides within a day (the two sources date some
    late games a day apart). One known team is enough: seven Division I teams have no ESPN id in the
    2011-2016 files. A known opponent must agree. When several games fit, the one with the agreeing
    opponent, then the same date, wins; each game is used once.

    Args:
        raw_schedule: An ESPN schedule release (``load_mbb_schedule`` / ``load_wbb_schedule``).
        ncaa_box: The NCAA team box (``load_ncaa_mbb_team_box`` / ``load_ncaa_wbb_team_box``).
        ncaa_schedule: The matching NCAA schedule, for the dates.

    Returns:
        Two rows per matched game: ``game_id, season, game_date, team_id, team_score`` and the four box
        counts a possession estimate needs. A game with no attempts or no turnovers on a side is left out.
    """
    dates = ncaa_schedule.select(
        pl.col("contest_id").cast(pl.Utf8), pl.col("game_date").str.to_date("%m/%d/%Y").alias("ncaa_date")
    ).unique("contest_id")
    box = ncaa_box.with_columns(
        pl.col("contest_id").cast(pl.Utf8),
        pl.col("season").cast(pl.Int64),
        pl.col("team_espn_team_id").cast(pl.Utf8).replace(_TEAM_ID_ALIASES).alias("key"),
        *(pl.col(c).cast(pl.Float64) for c in ("pts", "d_pts", *_STATS)),
    )
    usable = (pl.len() == 2) & ((pl.col("fga") > 0) & (pl.col("to") > 0) & (pl.col("pts") != pl.col("d_pts"))).all()
    box = box.filter(usable.over("contest_id")).join(dates, on="contest_id", how="inner", validate="m:1")
    lines = box.select("contest_id", "season", "ncaa_date", "team", "key", "pts", "d_pts", *_STATS)
    sides = lines.join(
        lines.select("contest_id", pl.col("team").alias("opp"), pl.col("key").alias("opp_ncaa_key")), on="contest_id"
    ).filter(pl.col("team") != pl.col("opp"))

    finals = _final_sides(raw_schedule)
    # a team's score identifies its line in a game, since a game cannot end level
    pairs = (
        finals.join(
            sides.drop_nulls("key"),
            left_on=["season", "team_key", "pts", "d_pts"],
            right_on=["season", "key", "pts", "d_pts"],
        )
        .with_columns(
            (pl.col("date") - pl.col("ncaa_date")).dt.total_days().abs().alias("days"),
            (pl.col("opp_key") == pl.col("opp_ncaa_key")).alias("same_opp"),
        )
        .filter((pl.col("days") <= 1) & pl.col("same_opp").fill_null(True))
        .sort(
            pl.col("same_opp").fill_null(False),
            "days",
            "game_id",
            "contest_id",
            descending=[True, False, False, False],
        )
        .unique("game_id", keep="first", maintain_order=True)
        .unique("contest_id", keep="first", maintain_order=True)
        .select("game_id", "contest_id")
    )
    return (
        finals.join(pairs, on="game_id", validate="m:1")
        .join(lines.select("contest_id", "pts", *_STATS), on=["contest_id", "pts"], validate="1:1")
        .select(
            "game_id",
            "season",
            pl.col("date").alias("game_date"),
            "team_id",
            pl.col("pts").alias("team_score"),
            *(pl.col(ncaa).alias(espn) for ncaa, espn in _STATS.items()),
        )
        .sort("game_id", "team_id")
    )


def _ncaa_loaders(league: str) -> tuple[_SeasonListLoader, _SeasonListLoader]:
    if league == "womens":
        from sportsdataverse.wbb.wbb_loaders import load_ncaa_wbb_schedule, load_ncaa_wbb_team_box

        return load_ncaa_wbb_team_box, load_ncaa_wbb_schedule
    from sportsdataverse.mbb.mbb_loaders import load_ncaa_mbb_schedule, load_ncaa_mbb_team_box

    return load_ncaa_mbb_team_box, load_ncaa_mbb_schedule


def fill_from_ncaa_box(team_box: pl.DataFrame, raw_schedule: pl.DataFrame, *, league: str) -> pl.DataFrame:
    """``team_box`` with the Division I games ESPN has no box for, in the :data:`NCAA_BOX_SEASONS`.

    In the :data:`NCAA_BOX_FIRST` seasons the NCAA line replaces ESPN's too. Columns the NCAA box
    cannot give are null in the added rows.

    Args:
        team_box: ESPN's team box for one or more seasons.
        raw_schedule: The same seasons' ESPN schedule release.
        league: ``"mens"`` / ``"womens"``.

    Returns:
        ``team_box`` itself when no season in it needs the NCAA box.

    Raises:
        InsufficientInputError: The NCAA files gave no game for a season that needs them. Rating it
            anyway would quietly go back to a few games per team.
    """
    if team_box.is_empty() or raw_schedule.is_empty():
        return team_box
    seasons = sorted(set(raw_schedule["season"].cast(pl.Int64).unique().to_list()) & NCAA_BOX_SEASONS[league])
    if not seasons:
        return team_box
    load_box, load_schedule = _ncaa_loaders(league)
    for season in seasons:
        games = division_one_games(raw_schedule.filter(pl.col("season").cast(pl.Int64) == season))
        rows = ncaa_box_rows(games, load_box([season]), load_schedule([season]))
        if rows.is_empty():
            raise InsufficientInputError(
                f"the {league} {season} NCAA team box matched no ESPN final; without it that season's ratings would "
                "miss the games ESPN has no team box for"
            )
        espn_ids = id_text(team_box, "game_id")
        if season in NCAA_BOX_FIRST[league]:
            team_box = team_box.filter(~espn_ids.is_in(rows["game_id"].unique().implode()))
        else:
            rows = rows.filter(~pl.col("game_id").is_in(team_box.select(espn_ids)["game_id"].unique().implode()))
        keep = [c for c in rows.columns if c in team_box.columns]
        team_box = pl.concat([team_box, rows.select(pl.col(c).cast(team_box.schema[c]) for c in keep)], how="diagonal")
    return team_box


__all__ = [
    "NCAA_BOX_FIRST",
    "NCAA_BOX_SEASONS",
    "PACE_PRIOR_POSS",
    "SCORE_ONLY_SEASONS",
    "division_one_games",
    "fill_from_ncaa_box",
    "ncaa_box_rows",
]
