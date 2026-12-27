"""Player and team stats added up from ESPN basketball play-by-play, for the NBA, WNBA and both college leagues.

One implementation behind ``calculate_{nba,wnba,mbb,wbb}_player_stats`` and ``..._team_stats``: the four
``load_*_pbp`` releases share their columns. See :func:`player_stats` and :func:`team_stats`.
"""

from __future__ import annotations

from dataclasses import dataclass

import polars as pl

from sportsdataverse._basketball_pbp_flags import HEAVE, SAYS_THREE, says_two

__all__ = ["COLLEGE", "NBA", "WNBA", "Rules", "player_stats", "team_stats"]


@dataclass(frozen=True)
class Rules:
    """What differs between the leagues' feeds and box scores.

    Attributes:
        arc: Feet from the hoop past which a field goal whose text does not say is a three; ``None`` where the text
            always says.
        team_rebounds: Whether a team's box score counts the rebounds credited to the team and not to a player.
        turnovers_from: The first season whose feed records turnovers and blocks; before it both, and possessions, are
            unknown.
        exhibitions: The team names of All-Star games, which ESPN files under the regular season.
    """

    arc: float | None
    team_rebounds: bool
    turnovers_from: int = 0
    exhibitions: str | None = None


#: "East", "Western Conf", "Team LeBron", "USA": no NBA or WNBA team is named so.
_ALL_STARS = r"(?i)^(?:team |east|west|world$|usa$)"
NBA = Rules(arc=24, team_rebounds=False, exhibitions=_ALL_STARS)
WNBA = Rules(arc=23, team_rebounds=False, exhibitions=_ALL_STARS)
COLLEGE = Rules(arc=None, team_rebounds=True, turnovers_from=2009)

_FLAGS = (
    *("is_field_goal", "is_made_shot", "is_free_throw", "is_rebound", "is_offensive_rebound", "is_deadball_rebound"),
    *("is_turnover", "is_team_turnover", "is_foul", "is_technical"),
)
#: The roles a play can name a player in; the last three only show that a player was in the game.
_ROLES = ("shooter", "assist", "rebound", "steal", "block", "turnover", "foul", "sub_in", "sub_out")
REQUIRED_COLUMNS: tuple[str, ...] = (
    *("season", "season_type", "game_id", "game_date", "team_id", "home_team_id", "away_team_id"),
    *("home_team_name", "away_team_name", "home_team_abbrev", "away_team_abbrev"),
    *(
        "text",
        "clock_minutes",
        "clock_seconds",
        "scoring_play",
        "score_value",
        "shot_distance",
        "possession_number",
        "offense_team_id",
    ),
    *("athlete_id_1", "athlete_name_1", "athlete_id_2", "athlete_name_2"),
    *_FLAGS,
    *(f"{role}_player_{part}" for role in _ROLES for part in ("id", "name")),
)
#: ESPN's season types: 2 is the regular season, 3 the playoffs or a college tournament, 5 the NBA's play-in.
_SEASON_TYPES: dict[str, tuple[int, ...]] = {"regular": (2,), "postseason": (3,), "both": ()}
_TEAM_NAMES = ("home_team_name", "away_team_name")
_PLAYER_KEYS = ("season", "team_id", "player_id")


def _three(rules: Rules) -> pl.Expr:
    """Whether a field goal was a three: its value, then its text, then how far out it was.

    Some NBA and WNBA seasons (2018-19 most of all) write a missed three as "misses 27-foot step back jumpshot". A
    shot from past the top of the arc is a three, and so is one 22 feet or more to the side, unless the text means
    a two (``says_two``).
    """
    text = pl.col("text").fill_null("")
    far = pl.lit(False)
    if rules.arc is not None:
        far = ((pl.col("shot_distance") >= rules.arc) | pl.col("_corner")).fill_null(False)
    return (
        pl.when(pl.col("score_value").is_in([2, 3]))
        .then(pl.col("score_value") == 3)
        .otherwise(text.str.contains(SAYS_THREE) | (far & ~says_two(text)))
    )


def _scored_two(columns: list[str]) -> pl.Expr:
    """Whether a shot the feed calls a made three put exactly two on its team's score and none on the other's.

    A three changed to a two on review keeps its value and its text, and only the running score moves. In the men's
    2024, 2025 and 2019 seasons the box score has one three fewer than the plays in each of the 49 games where this
    happens. The reverse, a two that puts three on the score, is no such sign: the box mostly calls it a two.
    """
    if not {"home_score", "away_score"} <= set(columns):
        return pl.lit(False)
    rise = {s: pl.col(f"{s}_score") - pl.col(f"{s}_score").shift(1).over("game_id") for s in ("home", "away")}
    home = pl.col("team_id") == pl.col("home_team_id")
    own = pl.when(home).then(rise["home"]).otherwise(rise["away"])
    other = pl.when(home).then(rise["away"]).otherwise(rise["home"])
    return (pl.col("is_made_shot") & (pl.col("score_value") == 3) & (own == 2) & (other == 0)).fill_null(False)


def _dead_ball(rules: Rules) -> pl.Expr:
    """Whether a rebound is one no box score counts.

    The ball is dead after a missed first free throw of two, and the college feed credits the shooting team with a
    rebound there. Recent seasons call it an "Offensive Rebound" like any other, so it is told by the next play: a free
    throw by the same team with no time gone.
    """
    if not rules.team_rebounds:
        return pl.col("rebound_player_id").is_null()

    def same_next(column: str) -> pl.Expr:
        return pl.col(column) == pl.col(column).shift(-1).over("game_id")

    again = pl.col("_ft").shift(-1).over("game_id") & pl.all_horizontal(
        same_next(c) for c in ("team_id", "clock_minutes", "clock_seconds")
    )
    return pl.col("is_deadball_rebound") | (pl.col("rebound_player_id").is_null() & again.fill_null(False))


def _second_fouls(plays: pl.DataFrame) -> pl.DataFrame:
    """The other half of every double foul, as a foul of its own.

    The feed gives a double technical or personal foul one row: the first player's, under that player's team, with the
    opponent it was also called on as the second athlete. The few that name one player twice are left as one foul.
    """
    double = pl.col("is_foul") & pl.col("text").fill_null("").str.contains(r"(?i)double (?:technical|personal)")
    twice = (pl.col("athlete_id_1") == pl.col("athlete_id_2")).fill_null(False)
    return plays.filter(double & ~twice & pl.col("team_id").is_not_null()).with_columns(
        team_id=pl.col("_other_id"),
        _other_id=pl.col("team_id"),
        foul_player_id=pl.col("athlete_id_2").cast(pl.Int64),
        foul_player_name=pl.col("athlete_name_2").cast(plays.schema["foul_player_name"]),
    )


def _plays(pbp: pl.DataFrame, rules: Rules, summary_level: str, season_type: str) -> pl.DataFrame:
    """The plays of the asked-for part of the season with their box-score flags and the other team's id."""
    if summary_level not in ("season", "game"):
        raise ValueError(f"Invalid summary_level {summary_level!r}; expected 'season' or 'game'.")
    if season_type not in _SEASON_TYPES:
        raise ValueError(f"Invalid season_type {season_type!r}; expected 'regular', 'postseason' or 'both'.")
    missing = [c for c in REQUIRED_COLUMNS if c not in pbp.columns]
    if missing:
        raise ValueError(f"Basketball play-by-play is missing: {', '.join(missing)}")
    wanted = _SEASON_TYPES[season_type]
    ids = ["season", "season_type", "game_id", "team_id", "home_team_id", "away_team_id", "offense_team_id"]
    pbp = pbp.select(*REQUIRED_COLUMNS, *[c for c in ("coordinate_y", "home_score", "away_score") if c in pbp.columns])
    plays = pbp.with_columns(
        pl.col(*ids, "possession_number").cast(pl.Int64),
        *[pl.col(f"{role}_player_id").cast(pl.Int64) for role in _ROLES],
        *[pl.col(c).cast(pl.Boolean).fill_null(False) for c in (*_FLAGS, "scoring_play")],
        _corner=(pl.col("coordinate_y").cast(pl.Float64).abs().is_between(22, 26))
        if "coordinate_y" in pbp.columns
        else pl.lit(False),
    )
    plays = plays.with_columns(_scored_two=_scored_two(pbp.columns))
    if rules.exhibitions is not None:
        named = [pl.col(c).cast(pl.String).fill_null("").str.contains(rules.exhibitions) for c in _TEAM_NAMES]
        plays = plays.filter(~pl.any_horizontal(named))
    if wanted:
        plays = plays.filter(pl.col("season_type").is_in(wanted))
    # a few free throws ("makes free throw clear path 1 of 2") are typed as shots
    free_throw = pl.col("is_free_throw") | pl.col("text").fill_null("").str.contains("(?i)free throw")
    plays = plays.with_columns(_ft=free_throw & (pl.col("is_field_goal") | pl.col("is_free_throw")))
    # since 2025-26 a missed end-of-period heave is no one's attempt, and ESPN's box leaves it off the team's line too
    heave = pl.col("text").fill_null("").str.contains(HEAVE) & ~pl.col("is_made_shot")
    plays = plays.with_columns(_shot=pl.col("is_field_goal") & ~pl.col("_ft"))
    plays = plays.with_columns(_fga=pl.col("_shot") & ~heave)
    home = pl.col("team_id") == pl.col("home_team_id")
    plays = plays.with_columns(
        _fgm=pl.col("_fga") & pl.col("is_made_shot"),
        _ftm=pl.col("_ft") & pl.col("scoring_play"),
        _three=pl.col("_fga") & _three(rules) & ~pl.col("_scored_two"),
        _reb=pl.col("is_rebound") & ~_dead_ball(rules),
        _pf=pl.col("is_foul") & ~pl.col("is_technical"),
        _other_id=pl.when(home).then(pl.col("away_team_id")).otherwise(pl.col("home_team_id")),
        # some college games of February 2025 leave the free throw shooter out of the shooter column
        shooter_player_id=pl.coalesce(
            "shooter_player_id", pl.when(pl.col("_ft")).then(pl.col("athlete_id_1").cast(pl.Int64))
        ),
        shooter_player_name=pl.coalesce(
            "shooter_player_name", pl.when(pl.col("_ft")).then(pl.col("athlete_name_1").cast(pl.String))
        ),
    )
    offensive = pl.col("is_offensive_rebound")
    plays = plays.with_columns(_oreb=pl.col("_reb") & offensive, _dreb=pl.col("_reb") & ~offensive)
    return pl.concat([plays, _second_fouls(plays)])


def _count(flag: str) -> pl.Expr:
    return pl.col(flag).sum().cast(pl.Int64)


#: What the shooter is credited with; the same counts over a team's plays are the team's.
_SHOOTING = {
    "field_goals_made": _count("_fgm"),
    "field_goals_attempted": _count("_fga"),
    "three_point_field_goals_made": (pl.col("_fgm") & pl.col("_three")).sum().cast(pl.Int64),
    "three_point_field_goals_attempted": _count("_three"),
    "free_throws_made": _count("_ftm"),
    "free_throws_attempted": _count("_ft"),
}
_REBOUNDING = {"offensive_rebounds": _count("_oreb"), "defensive_rebounds": _count("_dreb")}
_ROWS = pl.len().cast(pl.Int64)
#: Each role's plays, and what the player named in it is credited with.
_CREDITS: dict[str, tuple[pl.Expr, dict[str, pl.Expr]]] = {
    "shooter": (pl.col("_shot") | pl.col("_ft"), _SHOOTING),
    "rebound": (pl.col("_reb"), _REBOUNDING),
    "assist": (pl.col("_fgm"), {"assists": _ROWS}),
    "steal": (pl.lit(True), {"steals": _ROWS}),
    "block": (pl.lit(True), {"blocks": _ROWS}),
    "turnover": (pl.col("is_turnover"), {"turnovers": _ROWS}),
    "foul": (pl.col("_pf"), {"fouls": _ROWS}),
}


def _own_team(role: str) -> pl.Expr:
    """The team of a play's stealer or blocker.

    The NBA and WNBA name them on the other team's turnover or miss; college gives the steal and the block their own
    row, which is already the stealer's or blocker's team's.
    """
    on_other = pl.col("is_turnover") if role == "steal" else pl.col("is_field_goal")
    return pl.when(on_other).then(pl.col("_other_id")).otherwise(pl.col("team_id"))


def _role_rows(plays: pl.DataFrame, role: str) -> pl.DataFrame:
    """One row for every play a player is named on in ``role``, under the player's own team."""
    mask = _CREDITS[role][0] if role in _CREDITS else pl.lit(True)
    own = _own_team(role) if role in ("steal", "block") else pl.col("team_id")
    # a few old plays carry no team, so nobody can be credited
    known = pl.col(f"{role}_player_id").is_not_null() & pl.col("team_id").is_not_null()
    return plays.filter(mask & known).with_columns(
        player_id=pl.col(f"{role}_player_id"),
        player_name=pl.col(f"{role}_player_name").cast(pl.String),
        team_id=own,
        opponent_id=pl.when(own == pl.col("team_id")).then(pl.col("_other_id")).otherwise(pl.col("team_id")),
    )


def _technicals(plays: pl.DataFrame, everyone: pl.DataFrame) -> pl.DataFrame:
    """The technical fouls called on players, one row each.

    A coach's comes with an id but never a name (none of 161 in 12 seasons), and a player's nearly always with one, so
    a player is anyone it names or another play does. One called for it on the bench has not played in that game.
    """
    called = plays.filter(
        pl.col("is_technical") & pl.col("foul_player_id").is_not_null() & pl.col("team_id").is_not_null()
    ).with_columns(
        player_id=pl.col("foul_player_id"),
        player_name=pl.col("foul_player_name").cast(pl.String),
        opponent_id=pl.col("_other_id"),
        _played=pl.lit(False),
    )
    players = everyone.select(_PLAYER_KEYS).unique().with_columns(_known=pl.lit(True))
    called = called.join(players, on=_PLAYER_KEYS, how="left")
    return called.filter(pl.col("player_name").is_not_null() | pl.col("_known").is_not_null())


def _teams(plays: pl.DataFrame) -> pl.DataFrame:
    """One row per season and team id with the name and abbreviation it carries most often that season."""
    sides = [
        plays.select(
            "season",
            team_id=pl.col(f"{side}_team_id"),
            team=pl.col(f"{side}_team_name").cast(pl.String),
            team_abbreviation=pl.col(f"{side}_team_abbrev").cast(pl.String),
        )
        for side in ("home", "away")
    ]
    names = pl.concat(sides).group_by("season", "team_id", "team", "team_abbreviation").len()
    names = names.sort("len", "team", "team_abbreviation", descending=[True, False, False], nulls_last=True)
    return names.unique(["season", "team_id"], keep="first", maintain_order=True).drop("len")


def _named(out: pl.DataFrame, plays: pl.DataFrame, game: list[str]) -> pl.DataFrame:
    """``out`` with its team's name, and in game rows the opponent's."""
    teams = _teams(plays)
    out = out.join(teams, on=["season", "team_id"], how="left")
    if game:
        against = teams.select(
            "season", opponent_id="team_id", opponent="team", opponent_abbreviation="team_abbreviation"
        )
        out = out.join(against, on=["season", "opponent_id"], how="left")
    return out


def _unrecorded(out: pl.DataFrame, rules: Rules) -> pl.DataFrame:
    """``out`` with nulls for turnovers and blocks in the seasons whose feed has none, and so for possessions.

    Without the turnovers the feed's possession numbers run about 9% over the box score's estimate (men's 2008:
    73.2 a game against 66.9, correlation 0.75; 2016 and 2025 are within 1.5%, correlation 0.97).
    """
    unknown = ("turnovers", "team_turnovers", "blocks", "possessions")
    columns = [c for c in out.columns if c.removeprefix("opponent_") in unknown]
    return out.with_columns(pl.when(pl.col("season") >= rules.turnovers_from).then(pl.col(columns)))


def _ratio(numerator: pl.Expr | str, denominator: pl.Expr | str) -> pl.Expr:
    """``numerator`` over ``denominator``; null when that is zero."""
    top = pl.col(numerator) if isinstance(numerator, str) else numerator
    bottom = pl.col(denominator) if isinstance(denominator, str) else denominator
    return pl.when(bottom > 0).then(top / bottom)


def _shooting_rates(prefix: str = "") -> dict[str, pl.Expr]:
    """Shooting percentages, as fractions, from the counts, in the box score's names."""
    made, tried = pl.col(f"{prefix}field_goals_made"), pl.col(f"{prefix}field_goals_attempted")
    threes, free = pl.col(f"{prefix}three_point_field_goals_made"), pl.col(f"{prefix}free_throws_attempted")
    return {
        f"{prefix}field_goal_pct": _ratio(made, tried),
        f"{prefix}three_point_field_goal_pct": _ratio(threes, f"{prefix}three_point_field_goals_attempted"),
        f"{prefix}free_throw_pct": _ratio(f"{prefix}free_throws_made", free),
        f"{prefix}effective_field_goal_pct": _ratio(made + 0.5 * threes, tried),
        f"{prefix}true_shooting_pct": _ratio(f"{prefix}points", 2 * (tried + 0.44 * free)),
    }


_POINTS = (2 * pl.col("field_goals_made") + pl.col("three_point_field_goals_made") + pl.col("free_throws_made")).alias(
    "points"
)
_GAME_KEYS = ["game_id", "game_date", "season_type"]


def player_stats(
    pbp: pl.DataFrame, rules: Rules, *, summary_level: str = "season", season_type: str = "both"
) -> pl.DataFrame:
    """Box-score totals for each player from a frame of plays.

    Args:
        pbp: Plays from ``load_{nba,wnba,mbb,wbb}_pbp``, each game's in the order they came.
        rules: The league's :class:`Rules`.
        summary_level: ``"season"`` or ``"game"``.
        season_type: ``"regular"``, ``"postseason"`` or ``"both"``.

    Returns:
        One row per player and team, and per game for ``"game"``, most points first.

    Raises:
        ValueError: If a column is missing or an argument is not one of the above.

    Example:
        Totals for any league's plays::

            from sportsdataverse._common.basketball_season_stats import NBA, player_stats
            totals = player_stats(pbp, NBA, summary_level="game")
    """
    plays = _plays(pbp, rules, summary_level, season_type)
    game = list(_GAME_KEYS) if summary_level == "game" else []
    keys = [*_PLAYER_KEYS, *game]
    rows = {role: _role_rows(plays, role) for role in _ROLES}
    everyone = pl.concat([r.select(*_PLAYER_KEYS, *_GAME_KEYS, "opponent_id", "player_name") for r in rows.values()])
    technical = _technicals(plays, everyone)
    seen = pl.concat([everyone.with_columns(_played=pl.lit(True)), technical.select(*everyone.columns, "_played")])
    # the season's usual spelling, so every game of a player has the same one
    who = ["season", "player_id"]
    names = seen.drop_nulls("player_name").group_by(*who, "player_name").agg(_uses=pl.len())
    out = seen.group_by(keys).agg(
        games=pl.col("game_id").filter("_played").n_unique().cast(pl.Int64),
        opponent_id=pl.col("opponent_id").first(),
    )
    spelling = pl.col("player_name").sort_by("_uses", "player_name").last()
    out = out.join(names.group_by(who).agg(spelling), on=who, how="left")
    for role, (_, totals) in _CREDITS.items():
        out = out.join(rows[role].group_by(keys).agg(**totals), on=keys, how="left")
    out = out.join(technical.group_by(keys).agg(technical_fouls=_ROWS), on=keys, how="left")
    counts = [*(c for _, totals in _CREDITS.values() for c in totals), "technical_fouls"]
    out = out.with_columns(pl.col(counts).fill_null(0)).with_columns(
        _POINTS, rebounds=pl.col("offensive_rebounds") + pl.col("defensive_rebounds")
    )
    out = _named(_unrecorded(out, rules), plays, game).with_columns(**_shooting_rates())
    against = ["opponent_id", "opponent", "opponent_abbreviation"] if game else ["games"]
    lead = ["season", *game, "team_id", "team", "team_abbreviation", "player_id", "player_name", *against]
    order = ["points", "rebounds", "assists", "steals", "blocks", "turnovers", "fouls", "technical_fouls"]
    rest = [*_SHOOTING, *_REBOUNDING, *_shooting_rates()]
    return out.select(*lead, *order, *rest).sort("points", *lead[:-1], descending=[True] + [False] * (len(lead) - 1))


def _team_side(plays: pl.DataFrame, game: list[str], teams: pl.DataFrame) -> pl.DataFrame:
    """Every team's counting stats, whether or not the feed names the player."""
    keys = ["season", "team_id", *game]
    own = plays.group_by(keys).agg(
        **_SHOOTING,
        **_REBOUNDING,
        assists=_count("_ast"),
        turnovers=_count("is_turnover"),
        team_turnovers=_count("is_team_turnover"),
        technical_fouls=_count("is_technical"),
        fouls=_count("_pf"),
    )
    out = teams.join(own, on=keys, how="left")
    for role, name in (("steal", "steals"), ("block", "blocks")):
        rows = plays.filter(pl.col(f"_{role}")).with_columns(team_id=_own_team(role))
        out = out.join(rows.group_by(keys).agg(_ROWS.alias(name)), on=keys, how="left")
    held = plays.filter(pl.col("offense_team_id").is_not_null() & pl.col("possession_number").is_not_null())
    held = held.with_columns(team_id=pl.col("offense_team_id"))
    held = held.unique(["game_id", "team_id", "possession_number"]).group_by(keys).agg(possessions=_ROWS)
    return out.join(held, on=keys, how="left")


def team_stats(
    pbp: pl.DataFrame, rules: Rules, *, summary_level: str = "season", season_type: str = "both"
) -> pl.DataFrame:
    """Box-score totals, possessions, ratings and the four factors for each team from a frame of plays.

    Args:
        pbp: Plays from ``load_{nba,wnba,mbb,wbb}_pbp``, each game's in the order they came.
        rules: The league's :class:`Rules`.
        summary_level: ``"season"`` or ``"game"``.
        season_type: ``"regular"``, ``"postseason"`` or ``"both"``.

    Returns:
        One row per team, and per game for ``"game"``, best net rating first.

    Raises:
        ValueError: If a column is missing or an argument is not one of the above.

    Example:
        Totals for any league's plays::

            from sportsdataverse._common.basketball_season_stats import NBA, team_stats
            totals = team_stats(pbp, NBA, season_type="regular")
    """
    plays = _plays(pbp, rules, summary_level, season_type).with_columns(
        _ast=pl.col("_fgm") & pl.col("assist_player_id").is_not_null(),
        _steal=pl.col("steal_player_id").is_not_null(),
        _block=pl.col("block_player_id").is_not_null(),
    )
    by_game = ["season", *_GAME_KEYS]
    sides = [
        plays.select(*by_game, team_id=pl.col(f"{a}_team_id"), opponent_id=pl.col(f"{b}_team_id"))
        for a, b in (("home", "away"), ("away", "home"))
    ]
    teams = pl.concat(sides).unique()
    games = _team_side(plays, _GAME_KEYS, teams)
    counts = [c for c in games.columns if c not in (*by_game, "team_id", "opponent_id")]
    games = games.with_columns(pl.col(counts).fill_null(0)).with_columns(_POINTS)
    counts = ["points", *counts]
    other = games.select("game_id", opponent_id="team_id", **{f"opponent_{c}": c for c in counts})
    games = games.join(other, on=["game_id", "opponent_id"], how="left")
    game = list(_GAME_KEYS) if summary_level == "game" else []
    totals = [*counts, *[f"opponent_{c}" for c in counts]]
    out = games.group_by("season", "team_id", *game).agg(
        games=_ROWS, opponent_id=pl.col("opponent_id").first(), **{c: pl.col(c).sum() for c in totals}
    )
    out = _named(out.with_columns(rebounds=pl.col("offensive_rebounds") + pl.col("defensive_rebounds")), plays, game)
    return _team_columns(_unrecorded(out, rules), game)


def _team_columns(out: pl.DataFrame, game: list[str]) -> pl.DataFrame:
    """The team frame with its rates, in its published column order."""
    ends = pl.col("field_goals_attempted") + 0.44 * pl.col("free_throws_attempted") + pl.col("turnovers")
    opponent = "opponent_"
    out = out.with_columns(
        **_shooting_rates(),
        opponent_effective_field_goal_pct=_shooting_rates(opponent)[f"{opponent}effective_field_goal_pct"],
        offensive_rating=100 * _ratio("points", "possessions"),
        defensive_rating=100 * _ratio("opponent_points", "opponent_possessions"),
        turnover_pct=_ratio("turnovers", ends),
        offensive_rebound_pct=_ratio(
            "offensive_rebounds", pl.col("offensive_rebounds") + pl.col("opponent_defensive_rebounds")
        ),
        defensive_rebound_pct=_ratio(
            "defensive_rebounds", pl.col("defensive_rebounds") + pl.col("opponent_offensive_rebounds")
        ),
        free_throw_rate=_ratio("free_throws_attempted", "field_goals_attempted"),
    ).with_columns(net_rating=pl.col("offensive_rating") - pl.col("defensive_rating"))
    against = ["opponent_id", "opponent", "opponent_abbreviation"] if game else ["games"]
    lead = ["season", *game, "team_id", "team", "team_abbreviation", *against]
    first = ["points", "opponent_points", "possessions", "opponent_possessions"]
    first += ["offensive_rating", "defensive_rating", "net_rating"]
    middle = ["rebounds", *_REBOUNDING, "assists", "steals", "blocks", "turnovers", "team_turnovers"]
    middle += ["fouls", "technical_fouls", *_SHOOTING]
    factors = ["turnover_pct", "offensive_rebound_pct", "defensive_rebound_pct", "free_throw_rate"]
    rest = [*_shooting_rates(), "opponent_effective_field_goal_pct", *factors]
    return out.select(*lead, *first, *middle, *rest).sort(
        "net_rating", *lead[:-1], descending=[True] + [False] * (len(lead) - 1), nulls_last=True
    )
