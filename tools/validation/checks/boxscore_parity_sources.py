"""Box scores rebuilt from play-by-play, against the league's official box, for the sources no other check covers.

``boxscore_parity`` (CFB), ``boxscore_parity_nfl`` and ``boxscore_parity_bball`` grade the ESPN feeds. This
module holds the same question for the other sources: sum the plays per team and per player, join the official
box, and report how often each stat is equal and how far off the rest are. It is a measurement library, not a
registered check: it has no floors. ``tools/validation/box_report.py`` prints its rates in the weekly cron, report only.

Every builder but :func:`mlb_box` takes a published play frame and returns ``(team, player)``: one row per
``(game_id, team_id)`` and per ``(game_id, team_id, player_id)`` with one Int64 column per stat. :func:`compare`
grades either one.

The builders read the flags the parsers publish and do not repair them from the text: a play the parser left
unlabeled is a miss here, because that is what the check is for. What each one reads, and the scoring rules
it applies:

  * :func:`stats_v3_box` -- ``nba_stats_pbp`` / ``wnba_stats_pbp`` (playbyplayv3). An assist names its passer by
    last name, by initial, or by a longer prefix ("Jal. Williams"), so it is resolved to the one player of that
    team and game with the name. It stays unresolved when two teammates share the name or when the passer's
    own rows spell it another way. A double personal foul is one row with the
    first player's id; the second player is read from its text. A block with no player id (29 in the NBA's
    2025-26 season) counts for nobody. Technical fouls are not personal fouls, and the league's team
    line leaves out rebounds and turnovers charged to the team, so those rows count for nobody.
  * :func:`espn_nfl_box` -- ``espn_nfl_pbp``, per player (``boxscore_parity_nfl`` grades the team line). A
    play wiped out by a penalty counts for nobody, and a sack is not a pass attempt.
  * :func:`nhl_box` -- ``nhl_pbp_full``. Shootout rows never count, so a shootout win's extra team goal is
    missing by design. A goal with no shot type (put in by a defender) is not a shot on goal. A block by
    the shooter's own teammate is no block (the feed names the reason only since 2023-24). A ``match-penalty``
    is 15 minutes (since 2025-26 its row carries 5). The league's team line for hits, giveaways, takeaways
    and penalty minutes adds up its skaters, so a goalie's and a bench minor count for nobody. Teams are
    abbreviations.
  * :func:`pwhl_box` -- ``pwhl_pbp`` (HockeyTech), one row per event with a type and up to three players. A
    goal is also a ``shot`` row, so shots are the ``shot`` rows alone. ``player_id`` of a penalty is who
    served it; the box charges ``player_two_id``, who took it. A ``penaltyshot`` also counts as a shot.
    Compare blocks only at skater level. The official team box omits them.
  * :func:`mlb_box` -- one Stats API ``feed/live`` payload: ``liveData.plays.allPlays`` only.
    :func:`mlb_official_box` reads the same payload's ``liveData.boxscore``.
  * :func:`ncaa_baseball_box` -- ``ncaa_baseball_pbp`` (stats.ncaa.org text). Batters are names in whatever
    form the scorer typed, so players are keyed by last name and teams by school name. Additional runners get a steal or
    caught stealing when a clause names an unambiguous teammate seen in the game. At bats and
    sacrifices are only as good as the parser's play types: in 2025 team at bats are exact in about half the
    rows, because many ways of writing an out are left unlabeled.
    :func:`ncaa_baseball_official_box` puts the individual stats page on the same keys.
"""

from __future__ import annotations

from collections import Counter
from typing import Any, Iterable

import polars as pl

c = pl.col

_TEAM = ["game_id", "team_id"]
_PLAYER = ["game_id", "team_id", "player_id"]


def _fold(name: pl.Expr) -> pl.Expr:
    """A name without accents: the play text writes "Doncic" where the player column has "Dončić"."""
    return name.cast(pl.String).str.normalize("NFKD").str.replace_all(r"\p{M}", "").str.to_lowercase().str.strip_chars()


def _n(flag: pl.Expr) -> pl.Expr:
    return flag.fill_null(False).cast(pl.Int64).sum()


def compare(ours: pl.DataFrame, official: pl.DataFrame, key: list[str], stats: Iterable[str]) -> pl.DataFrame:
    """Grade a rebuilt box against the official one, over the official rows.

    An official row the plays never produced is a miss on every stat it has a non-zero value for, and a match
    where the official value is 0 (nothing happened and nothing was rebuilt). Stats are whole numbers.

    Args:
        ours: Rebuilt box, one row per ``key``.
        official: Official box, one row per ``key``, the same stat names.
        key: Join columns; their dtypes must match on both sides.
        stats: Stat columns to grade.

    Returns:
        One row per stat that has an official value: ``n`` (official rows with the value), ``joined_pct``, ``exact`` and ``exact_pct``,
        ``nonzero_n`` / ``nonzero_exact_pct`` (rows where either side is above 0: the honest rate for rare
        player stats), ``off_by_1_pct`` (of the misses), ``mean_abs_miss``, ``ours_high`` / ``ours_low``
        (misses by sign) and ``bias_pct`` (our total over the official total, minus 1; null when that is 0).
        Rebuilt rows with no official row are not graded, only counted: ``ours_only`` is how many of them
        have the stat.

    Raises:
        TypeError: If a join key has a different dtype on each side.
        ValueError: If either side repeats a key or holds a fraction.
    """
    stats = list(stats)
    joined = _join(ours, official, key, stats)
    extra = ours.join(official, on=key, how="anti")
    out = []
    for s in stats:
        d = c(f"ours_{s}") - c(s)
        rows = joined.filter(c(s).is_not_null())
        if not rows.height:
            continue
        out.append(
            rows.select(
                stat=pl.lit(s),
                n=pl.len(),
                joined_pct=100.0 * c("__ours").mean(),
                exact=(d == 0).sum(),
                exact_pct=100.0 * (d == 0).mean(),
                nonzero_n=((c(s) != 0) | (c(f"ours_{s}") != 0)).sum(),
                nonzero_exact_pct=100.0 * (d == 0).filter((c(s) != 0) | (c(f"ours_{s}") != 0)).mean(),
                off_by_1_pct=100.0 * (d.abs() == 1).filter(d != 0).mean(),
                mean_abs_miss=d.abs().filter(d != 0).mean(),
                ours_high=(d > 0).sum(),
                ours_low=(d < 0).sum(),
                bias_pct=pl.when(c(s).sum() != 0).then(100.0 * (c(f"ours_{s}").sum() / c(s).sum() - 1)),
                ours_only=pl.lit(extra.filter(c(s).fill_null(0) != 0).height),
            )
        )
    return pl.concat(out, how="vertical_relaxed") if out else pl.DataFrame()


def misses(ours: pl.DataFrame, official: pl.DataFrame, key: list[str], stats: Iterable[str]) -> pl.DataFrame:
    """Every (row, stat) whose rebuilt value differs from the official one, for reading by hand.

    Args:
        ours: Rebuilt box.
        official: Official box.
        key: Join columns.
        stats: Stat columns to compare.

    Returns:
        ``key``, ``stat``, ``ours``, ``official``, ``diff`` and ``joined`` (False: the plays have no such row).
        Empty when ``stats`` is.

    Raises:
        TypeError: If a join key has a different dtype on each side.
        ValueError: If either side repeats a key or holds a fraction.
    """
    stats = list(stats)
    joined = _join(ours, official, key, stats)
    parts = [
        joined.filter(c(s).is_not_null() & (c(f"ours_{s}") != c(s))).select(
            *key,
            stat=pl.lit(s),
            ours=c(f"ours_{s}"),
            official=c(s),
            diff=c(f"ours_{s}") - c(s),
            joined=c("__ours"),
        )
        for s in stats
    ]
    return pl.concat(parts) if parts else pl.DataFrame()


def _join(ours: pl.DataFrame, official: pl.DataFrame, key: list[str], stats: Iterable[str]) -> pl.DataFrame:
    stats = list(stats)
    for k in key:
        if ours.schema[k] != official.schema[k]:
            raise TypeError(f"join key {k!r}: {ours.schema[k]} vs {official.schema[k]}")
    for name, f in (("ours", ours), ("official", official)):
        if f.select(key).is_duplicated().any():
            raise ValueError(f"{name}: repeated {key}")
        if fractions := [s for s in stats if f.filter(c(s).cast(pl.Float64) % 1 != 0).height]:
            raise ValueError(f"{name}: fractions in {fractions}")
    mine = ours.select(*key, *[c(s).cast(pl.Int64).alias(f"ours_{s}") for s in stats], __ours=pl.lit(True))
    return (
        official.select(*key, *[c(s).cast(pl.Int64) for s in stats])
        .join(mine, on=key, how="left")
        .with_columns(c("__ours").fill_null(False), *[c(f"ours_{s}").fill_null(0) for s in stats])
    )


#: Stats :func:`stats_v3_box` rebuilds, with the official column of the ``*_stats_*_boxscores`` releases.
STATS_V3 = {
    "points": "points",
    "fgm": "field_goals_made",
    "fga": "field_goals_attempted",
    "fg3m": "three_pointers_made",
    "fg3a": "three_pointers_attempted",
    "ftm": "free_throws_made",
    "fta": "free_throws_attempted",
    "oreb": "rebounds_offensive",
    "dreb": "rebounds_defensive",
    "reb": "rebounds_total",
    "ast": "assists",
    "stl": "steals",
    "blk": "blocks",
    "tov": "turnovers",
    "pf": "fouls_personal",
}


def _v3_name(value: pl.Expr) -> pl.Expr:
    """Normalize typography without shortening a player's name or accepting blank aliases."""
    name = _fold(value).str.replace_all("’", "'").str.replace_all(r"\s+", " ")
    return pl.when(name != "").then(name)


def stats_v3_box(pbp: pl.DataFrame) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Team and player box from a ``nba_stats_pbp`` / ``wnba_stats_pbp`` release frame.

    Args:
        pbp: Plays of one or more games.

    Returns:
        ``(team, player)`` with the :data:`STATS_V3` stats.
    """
    # A team event can repeat the team ID in both fields. Neither spelling is a player.
    team_event = (c("team_id") == 0) | (c("person_id") == c("team_id"))
    assister = c("assist_player_name") if "assist_player_name" in pbp else pl.lit(None, dtype=pl.String)
    # The published flag can survive when the name is unavailable. Do not reconstruct
    # missing flags from description text or invent a player to balance the team line.
    flagged = c("is_assisted") if pbp.schema.get("is_assisted") == pl.Boolean else pl.lit(None, dtype=pl.Boolean)
    p = pbp.with_columns(
        team_play=(team_event & (c("person_id") > 1_000_000_000)).fill_null(False),
        assist_name=_v3_name(assister),
        description=c("description").cast(pl.String).str.strip_chars(),
    ).with_columns(team=pl.when(c("team_play")).then(c("person_id")).otherwise(c("team_id")))
    p = p.filter(c("team") > 0).with_columns(
        made=c("is_made_shot").fill_null(False),
        shot=(c("is_made_shot") | c("is_missed_shot")).fill_null(False),
        ft=c("is_free_throw").fill_null(False),
        # The scorer's running points confirm a make. A truncated attempt can still
        # name a free throw, and the absence of a MISS prefix alone proves nothing.
        hit=c("description").str.contains(r"(?i)\bfree throw\b.*\([0-9]+ PTS?\)")
        & ~c("description").str.contains(r"(?i)\bMISS\b"),
        assisted=flagged.fill_null(c("assist_name").is_not_null()),
        three=c("shot_value") == 3,
    )
    personal = c("is_foul").fill_null(False) & ~c("is_technical").fill_null(False)
    count = {
        "points": (
            pl.when(c("made")).then(c("shot_value")).when(c("ft") & c("hit")).then(1).otherwise(0).cast(pl.Int64).sum()
        ),
        "fgm": _n(c("made")),
        "fga": _n(c("shot")),
        "fg3m": _n(c("made") & c("three")),
        "fg3a": _n(c("shot") & c("three")),
        "ftm": _n(c("ft") & c("hit")),
        "fta": _n(c("ft")),
        "stl": _n(c("is_steal")),
        "blk": _n(c("is_block")),
        "tov": _n(c("is_turnover") & ~c("team_play")),
        "pf": _n(personal),
    }
    reb = {
        "oreb": _n(c("is_rebound") & c("is_offensive_rebound") & ~c("team_play")),
        "dreb": _n(c("is_rebound") & ~c("is_offensive_rebound").cast(pl.Boolean) & ~c("team_play")),
        "reb": _n(c("is_rebound") & ~c("team_play")),
    }
    who = {"game_id": c("game_id"), "team_id": c("team")}
    team = p.group_by(**who).agg(**count, **reb, ast=_n(c("made") & c("assisted")))
    people = p.filter(~c("team_play") & (c("person_id") > 0))
    player = people.group_by(**who, player_id=c("person_id")).agg(**count, **reb)
    # The play text opens with the player's name, prefixed when the last name is not enough: "Jal. Williams 3PT ...".
    prefixed = c("description").str.extract(r"^\s*(?:MISS )?([A-Z][a-z]+\. [\w'-]+(?: (?:Jr\.|Sr\.|II|III|IV))?)")
    names = (
        pl.concat(
            people.select(**who, name=_v3_name(name), player_id=c("person_id"))
            for name in (c("player_name"), c("player_name_i"), prefixed)
        )
        .drop_nulls()
        .unique()
        .filter(pl.len().over("game_id", "team_id", "name") == 1)
    )
    assists = (
        p.filter(c("made") & c("assisted") & c("assist_name").is_not_null())
        .select(**who, name=c("assist_name"), shooter=c("person_id"))
        .join(names, on=["game_id", "team_id", "name"], how="inner")
        .filter(c("player_id").ne_missing(c("shooter")))
        .group_by(_PLAYER)
        .agg(ast=pl.len().cast(pl.Int64))
    )
    player = player.join(assists, on=_PLAYER, how="left").with_columns(c("ast").fill_null(0))
    # "Foul : Double Personal - Claxton (2 PF), Poeltl (2 PF)" carries Claxton's id only.
    second = (
        p.filter(personal & c("description").str.contains("(?i)double personal"))
        .select(**who, name=_v3_name(c("description").str.extract(r"\),\s*(.+?)\s*\(")))
        .rename({"team_id": "first"})
        .join(people.select(**who).unique(), on="game_id")
        .filter(c("team_id") != c("first"))
        .join(names, on=["game_id", "team_id", "name"], how="left")
    )

    def with_second(box: pl.DataFrame, key: list[str]) -> pl.DataFrame:
        more = second.drop_nulls(key).group_by(key).agg(more=pl.len().cast(pl.Int64))
        return box.join(more, on=key, how="left").with_columns(pf=c("pf") + c("more").fill_null(0)).drop("more")

    return with_second(team, _TEAM), with_second(player, _PLAYER)


#: Stats :func:`espn_nfl_box` rebuilds: stat -> (play flag, yards column or None, player column).
_NFL_CREDITS: dict[str, tuple[str, str | None, str]] = {
    "completions": ("completion", None, "passer_player_id"),
    "pass_attempts": ("pass_attempt", None, "passer_player_id"),
    "pass_yards": ("completion", "yds_receiving", "passer_player_id"),
    "pass_tds": ("pass_td", None, "passer_player_id"),
    "interceptions": ("int", None, "passer_player_id"),
    "carries": ("rush", None, "rusher_player_id"),
    "rush_yards": ("rush", "yds_rushed", "rusher_player_id"),
    "rush_tds": ("rush_td", None, "rusher_player_id"),
    "receptions": ("completion", None, "receiver_player_id"),
    "rec_yards": ("completion", "yds_receiving", "receiver_player_id"),
    "targets": ("target", None, "receiver_player_id"),
}
ESPN_NFL = list(_NFL_CREDITS)


def _nfl_whole(frame: pl.DataFrame, column: str) -> pl.Expr:
    """Keep signed whole values. A fractional gain must not be truncated or cancel another bad play."""
    dtype = frame.schema.get(column)
    if dtype is None or not (dtype.is_numeric() or dtype == pl.String):
        return pl.lit(None, dtype=pl.Int64)
    value = c(column).cast(pl.Int64, strict=False)
    if dtype.is_float() or dtype.is_decimal():
        return pl.when(c(column) == value).then(value)
    return value


def espn_nfl_box(pbp: pl.DataFrame) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Team and player passing, rushing and receiving lines from an ``espn_nfl_pbp`` release frame.

    Args:
        pbp: Plays of one or more games.

    Returns:
        ``(team, player)`` with the :data:`ESPN_NFL` stats; the team is the play's ``start.pos_team.id``.
    """
    p = pbp.filter(~c("penalty_no_play").fill_null(False)).rename({"start.pos_team.id": "team"})
    # A completion without measured yardage still counts for both the passer and receiver.
    # Only affected yard totals become unknown. The same rule applies to carries.
    yards = {stat: _nfl_whole(p, col) for stat, (_, col, _) in _NFL_CREDITS.items() if col}
    return _credits(p, {s: [(c(flag), "team", who)] for s, (flag, _, who) in _NFL_CREDITS.items()}, yards)


NHL_SKATER = ["goals", "assists", "shots_on_goal", "hits", "blocked_shots", "giveaways", "takeaways", "pim"]


def _credits(
    p: pl.DataFrame, credits: dict[str, list[tuple[pl.Expr, str, str]]], amount: dict[str, pl.Expr]
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Sum ``(flag, team column, player column)`` credits per stat into ``(team, player)`` boxes."""
    long = pl.concat(
        p.filter(flag.fill_null(False)).select(
            "game_id",
            team_id=c(team),
            player_id=c(who),
            stat=pl.lit(stat),
            value=amount.get(stat, pl.lit(1)).cast(pl.Int64),
        )
        for stat, rows in credits.items()
        for flag, team, who in rows
    )

    def total(stat: str) -> pl.Expr:
        # No events means zero. An event with an unknown amount makes only this sum unknown.
        values = c("value").filter(c("stat") == stat)
        return pl.when(values.is_not_null().all()).then(values.sum()).alias(stat)

    def box(d: pl.DataFrame, key: list[str]) -> pl.DataFrame:
        return d.group_by(key).agg(total(stat) for stat in credits)

    return box(long, _TEAM), box(long.filter(c("player_id").is_not_null()), _PLAYER)


def _hockey_number(frame: pl.DataFrame, field: str, minimum: int = 1) -> pl.Expr:
    """A fractional ID must not alias a real player, nor may fractional minutes be truncated."""
    dtype = frame.schema[field]
    if not (dtype.is_numeric() or dtype == pl.String):
        return pl.lit(None, dtype=pl.Int64)
    value = c(field)
    if dtype == pl.String:
        value = value.str.strip_chars().str.replace(r"\.0+$", "")
    whole = value.cast(pl.Int64, strict=False)
    valid = whole >= minimum
    if dtype.is_float() or dtype.is_decimal():
        valid &= whole == value
    return pl.when(valid).then(whole)


def _assists(scorer: str, first: str, second: str, goal: pl.Expr, *, nhl: bool) -> list[tuple[pl.Expr, str, str]]:
    """No scorer can assist their own goal, and a repeated helper earns only one assist."""
    primary = c(first).is_not_null() & c(first).ne_missing(c(scorer))
    secondary = c(second).is_not_null() & c(second).ne_missing(c(scorer))
    if nhl:
        primary &= (c("event_player_2_type") == "Assist").fill_null(False)
        secondary &= (c("event_player_3_type") == "Assist").fill_null(False)
    secondary &= ~primary | c(second).ne_missing(c(first))
    return [(goal & primary, "team", first), (goal & secondary, "team", second)]


def nhl_box(pbp: pl.DataFrame) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Team and skater box from an ``nhl_pbp_full`` release frame; ``team_id`` is the team abbreviation.

    Args:
        pbp: Plays of one or more games.

    Returns:
        ``(team, player)`` with the :data:`NHL_SKATER` stats.
    """
    p = pbp.filter(c("period_type") != "SHOOTOUT").rename({"event_team_abbr": "team"})
    one, two, three = "event_player_1_id", "event_player_2_id", "event_player_3_id"
    ids = (one, two, three, "home_goalie_id", "away_goalie_id")
    p = p.with_columns(**{field: _hockey_number(p, field) for field in ids})
    goalies = pl.concat(
        p.select("game_id", event_player_1_id=g).drop_nulls().unique() for g in ("home_goalie_id", "away_goalie_id")
    ).unique()
    p = p.join(goalies.with_columns(goalie=pl.lit(True)), on=["game_id", "event_player_1_id"], how="left")
    kind = c("event_type")
    skater = c("event_player_1_id").is_not_null() & c("goalie").is_null()
    minutes = _hockey_number(p, "penalty_minutes", minimum=0)
    return _credits(
        p,
        {
            "goals": [(kind == "GOAL", "team", one)],
            "assists": _assists(one, two, three, kind == "GOAL", nhl=True),
            "shots_on_goal": [((kind == "SHOT") | ((kind == "GOAL") & c("secondary_type").is_not_null()), "team", one)],
            "hits": [((kind == "HIT") & skater, "team", one)],
            "blocked_shots": [
                ((kind == "BLOCKED_SHOT") & (c("reason").fill_null("blocked") == "blocked"), "team", two)
            ],
            "giveaways": [((kind == "GIVEAWAY") & skater, "team", one)],
            "takeaways": [((kind == "TAKEAWAY") & skater, "team", one)],
            "pim": [((kind == "PENALTY") & skater, "team", one)],
        },
        {"pim": pl.when(c("secondary_type") == "match-penalty").then(15).otherwise(minutes)},
    )


PWHL_SKATER = ["goals", "assists", "shots", "hits", "blocked_shots", "penalty_minutes"]


def pwhl_box(pbp: pl.DataFrame) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Team and skater box from a ``pwhl_pbp`` release frame.

    Args:
        pbp: Plays of one or more games.

    Returns:
        ``(team, player)`` with the :data:`PWHL_SKATER` stats; both ids are Int64. The league's team box has no
        blocked shots. For blocks, a known shooter's opponent is the fallback when the blocker has no
        independent shooting evidence. Contradictory identities stay unassigned for the invalid-key audit.
    """
    home, away = _hockey_number(pbp, "home_team_id"), _hockey_number(pbp, "away_team_id")
    matchup = home.is_not_null() & away.is_not_null() & (home != away)
    side = (
        pl.when(c("team_id").is_null())
        .then(_hockey_number(pbp, "player_team_id"))
        .otherwise(_hockey_number(pbp, "team_id"))
    )
    ids = ("player_id", "player_two_id", "player_three_id")
    p = pbp.with_columns(
        team=pl.when(~matchup | (side == home) | (side == away)).then(side),
        **{field: _hockey_number(pbp, field) for field in ids},
    )
    kind = c("event")
    # A teammate can block a shot. Use the blocker's own goals/shots in this game only.
    shooters = (
        p.filter(matchup & kind.is_in(["goal", "shot", "penaltyshot"]) & c("team").is_not_null())
        .group_by("game_id", player_two_id=c("player_id"))
        .agg(blocker_team=c("team").first(), sides=c("team").n_unique())
    )
    p = p.join(shooters, on=["game_id", "player_two_id"], how="left")
    opponent = pl.when(c("team") == home).then(away).when(c("team") == away).then(home)
    blocker = pl.when(c("sides").is_null()).then(opponent).when(c("sides") == 1).then(c("blocker_team"))
    resolved = matchup & c("team").is_not_null() & ((blocker == home) | (blocker == away))
    p = p.with_columns(other=pl.when(resolved).then(blocker))
    return _credits(
        p,
        {
            "goals": [(kind == "goal", "team", "player_id")],
            "assists": _assists(*ids, kind == "goal", nhl=False),
            "shots": [(kind.is_in(["shot", "penaltyshot"]), "team", "player_id")],
            "hits": [(kind == "hit", "team", "player_id")],
            "blocked_shots": [(kind == "blocked_shot", "other", "player_two_id")],  # the row names the shooter's team
            "penalty_minutes": [(kind == "penalty", "team", "player_two_id")],
        },
        {"penalty_minutes": _hockey_number(p, "penalty_length", minimum=0)},
    )


#: Batting stats :func:`mlb_box` rebuilds, with the Stats API box key.
MLB_BATTING = {
    "pa": "plateAppearances",
    "ab": "atBats",
    "r": "runs",
    "h": "hits",
    "2b": "doubles",
    "3b": "triples",
    "hr": "homeRuns",
    "rbi": "rbi",
    "bb": "baseOnBalls",
    "so": "strikeOuts",
    "hbp": "hitByPitch",
    "sb": "stolenBases",
    "cs": "caughtStealing",
}
#: Pitching stats :func:`mlb_box` rebuilds.
MLB_PITCHING = {
    "outs": "outs",
    "h": "hits",
    "r": "runs",
    "er": "earnedRuns",
    "bb": "baseOnBalls",
    "so": "strikeOuts",
    "hr": "homeRuns",
}
_HITS = {"single": "1b", "double": "2b", "triple": "3b", "home_run": "hr"}
_WALKS = {"walk", "intent_walk"}
_NO_AB = _WALKS | {
    "hit_by_pitch",
    "sac_bunt",
    "sac_fly",
    "sac_bunt_double_play",
    "sac_fly_double_play",
    "catcher_interf",
}
_STRIKEOUTS = {"strikeout", "strikeout_double_play", "strikeout_triple_play"}


def _long(rows: "Counter[tuple[Any, ...]]", stats: Iterable[str]) -> pl.DataFrame:
    """``{(game, team, player, stat): n}`` as one row per player with a column per stat."""
    keys = sorted({k[:3] for k in rows})
    schema = {k: pl.Int64 for k in [*_PLAYER, *stats]}
    return pl.DataFrame([{**dict(zip(_PLAYER, k)), **{s: rows[(*k, s)] for s in stats}} for k in keys], schema=schema)


def mlb_box(payload: dict[str, Any]) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Batter and pitcher boxes from one ``feed/live`` payload's plays.

    A plate appearance is a play whose batter reached or was put out on the play's own event:
    an inning that ends on a runner (``caught_stealing_2b``, ``pickoff_1b``, ...) leaves the batter with none.

    Args:
        payload: A Stats API ``/game/{pk}/feed/live`` body.

    Returns:
        ``(batters, pitchers)`` with the :data:`MLB_BATTING` and :data:`MLB_PITCHING` stats.
    """
    game = payload["gamePk"]
    ids = {side: payload["gameData"]["teams"][side]["id"] for side in ("away", "home")}
    bat: Counter[tuple[Any, ...]] = Counter()
    arm: Counter[tuple[Any, ...]] = Counter()
    for play in payload["liveData"]["plays"]["allPlays"]:
        kind = play["result"].get("eventType")
        batter, pitcher = play["matchup"]["batter"]["id"], play["matchup"]["pitcher"]["id"]
        top = play["about"]["halfInning"] == "top"
        offense, defense = (ids["away"], ids["home"]) if top else (ids["home"], ids["away"])

        def hit(stat: str, n: int = 1, who: int = batter, team: int = offense) -> None:
            bat[(game, team, who, stat)] += n

        def allow(stat: str, n: int = 1, who: int = pitcher, team: int = defense) -> None:
            arm[(game, team, who, stat)] += n

        moves = play["runners"]
        if any(m["details"]["eventType"] == kind and m["details"]["runner"]["id"] == batter for m in moves):
            hit("pa")
            hit("ab", kind not in _NO_AB)
            hit("rbi", play["result"].get("rbi") or 0)
            if kind in _HITS:
                hit("h")
                allow("h")
                hit(_HITS[kind])
            if kind == "home_run":
                allow("hr")
            for stat, kinds in (("bb", _WALKS), ("so", _STRIKEOUTS), ("hbp", {"hit_by_pitch"})):
                if kind in kinds:
                    hit(stat)
                    allow(stat)
        for m in moves:
            d, runner = m["details"], m["details"]["runner"]["id"]
            if m["movement"]["end"] == "score":
                hit("r", who=runner)
                charged = (d.get("responsiblePitcher") or {}).get("id") or pitcher
                allow("r", who=charged)
                allow("er", bool(d.get("earned")), who=charged)
            if m["movement"]["isOut"]:
                allow("outs")
        # One steal can be split over several movement rows of the same runner.
        for runner, event in {(m["details"]["runner"]["id"], m["details"]["eventType"] or "") for m in moves}:
            hit("sb", event.startswith("stolen_base"), who=runner)
        # The box charges a runner who is safe only because of an error. ``movementReason`` names him; a
        # runner who moves up on the same event has the event type but another reason.
        for _, runner in {
            (m["details"].get("playIndex"), m["details"]["runner"]["id"])
            for m in moves
            if "caught_stealing" in (m["details"].get("movementReason") or "")
        }:
            hit("cs", who=runner)
    return _long(bat, MLB_BATTING), _long(arm, MLB_PITCHING)


def mlb_official_box(payload: dict[str, Any]) -> tuple[pl.DataFrame, pl.DataFrame]:
    """The same two frames as :func:`mlb_box` from the payload's own ``liveData.boxscore``.

    Args:
        payload: A Stats API ``/game/{pk}/feed/live`` body.

    Returns:
        ``(batters, pitchers)``, one row per player the box lists with that kind of line.
    """
    out: dict[str, list[dict[str, Any]]] = {"batting": [], "pitching": []}
    for side in payload["liveData"]["boxscore"]["teams"].values():
        for player in side["players"].values():
            for group, stats in (("batting", MLB_BATTING), ("pitching", MLB_PITCHING)):
                line = player["stats"].get(group)
                if line:
                    key = dict(zip(_PLAYER, (payload["gamePk"], side["team"]["id"], player["person"]["id"])))
                    out[group].append({**key, **{s: line.get(k) for s, k in stats.items()}})
    bat, arm = (
        pl.DataFrame(out[g], schema={k: pl.Int64 for k in [*_PLAYER, *s]})
        for g, s in (("batting", MLB_BATTING), ("pitching", MLB_PITCHING))
    )
    return bat, arm


#: Stats :func:`ncaa_baseball_box` rebuilds, with the column of the individual stats page.
NCAA_BATTING = {k: k for k in ("ab", "r", "h", "2b", "3b", "hr", "rbi", "bb", "hbp", "k", "sf", "sh", "sb", "cs")}
_NCAA_PA = {
    *("single", "double", "triple", "home_run", "strikeout", "groundout", "flyout", "popup", "lineout"),
    *("foulout", "fielders_choice", "double_play", "reached_on_error", "walk", "hit_by_pitch"),
}


def _surname(name: pl.Expr) -> pl.Expr:
    """``Leonard,Brooks`` / ``Leonard, B.`` / ``B. Leonard`` / ``Brooks Leonard`` / ``LEONARD`` -> ``leonard``."""
    name = _fold(name).str.replace(r"[\s,]+(jr|sr|ii|iii|iv)\.?$", "")
    last = (
        pl.when(name.str.contains(","))
        .then(name.str.extract(r"^([^,]+)"))
        .otherwise(pl.coalesce(name.str.extract(r"^\S+\s+(.+)$"), name))
    )
    return last.str.replace(r"\s(jr|sr|ii|iii|iv)\.?$", "").str.replace_all(r"[^a-z]", "").replace("", None)


def _runner_text() -> pl.Expr:
    """Collapse repeated scoring clauses on one play, never across plays or bases."""
    text = c("description").fill_null("")
    normalized = (
        text.str.replace_all(r"(?:;|3a)\s+", "; ")
        .str.replace_all(r",\s+", ",")
        .str.split("; ")
        .list.eval(pl.element().str.strip_chars_end(". "))
        .list.unique(maintain_order=True)
        .list.join("; ")
    )
    return pl.when(text.str.contains(r"\bstole\b|caught stealing")).then(normalized).otherwise(text)


def _secondary_steals(named: pl.DataFrame, player: pl.DataFrame) -> pl.DataFrame:
    """Attribute additional NCAA runner clauses without counting the same steal twice."""
    # Some scorers' semicolons arrive as the literal "3a". Keep punctuation in
    # player names and require the full Last,First elsewhere on this side.
    text = c("description").fill_null("")
    pattern = r"(?:;|3a)\s+([\p{L}'-]+,\s*[\p{L}'-]+) (stole (?:second|third|home)|(?:is )?out caught stealing)\b"
    plays = named.filter(text.str.contains(pattern)).select(
        *_TEAM,
        subject="player_id",
        kind="play_type",
        clause=text.str.extract_all(pattern),
        first=text.str.replace_all(r"(?:;|3a)\s+", ";").str.split(";").list.first(),
    )
    if plays.is_empty():
        return player
    names = (
        named.select(*_PLAYER, runner=c("batter").str.replace_all(r",\s+", ","))
        .unique()
        .filter(pl.len().over(_PLAYER) == 1)
    )
    clauses = (
        plays.with_row_index("_play")
        .explode("clause", empty_as_null=False)
        .with_columns(runner=c("clause").str.extract(pattern, 1), steal=c("clause").str.contains("stole "))
        .with_columns(player_id=_surname(c("runner")))
        .with_columns(own_clause=(c("subject") == c("player_id")).any().over("_play", "steal"))
    )
    # A mislabeled advance loses its credit even if the recipient is absent
    # from a partial game. The parser may select a subject after the first
    # clause, so check every matching clause before debiting that subject.
    others = clauses.filter(c("subject") != c("player_id"))
    remove = (
        others.filter(~c("own_clause"))
        .unique(["_play", "steal"])
        .select(
            *_TEAM,
            player_id="subject",
            _sb=-(c("steal") & (c("kind") == "stolen_base") & ~c("first").str.contains(r"\bstole\b")).cast(pl.Int64),
            _cs=-(
                ~c("steal") & c("kind").is_in(["out", "caught_stealing"]) & ~c("first").str.contains("caught stealing")
            ).cast(pl.Int64),
        )
    )
    # A runner can steal two different bases. Repeated identical wording
    # alone is insufficient evidence of another steal.
    # A plate appearance may also name its own batter stealing later in
    # the description. Include it only when the base counts gave no credit.
    credited = (
        pl.when(c("steal")).then(c("kind") == "stolen_base").otherwise(c("kind").is_in(["out", "caught_stealing"]))
    )
    credits = (
        clauses.filter((c("subject") != c("player_id")) | ~credited)
        .unique(["_play", "runner", "clause"])
        .join(names, on=[*_PLAYER, "runner"], how="semi")
    )
    add = credits.select(*_PLAYER, _sb=c("steal").cast(pl.Int64), _cs=(~c("steal")).cast(pl.Int64))
    delta = pl.concat([add, remove]).group_by(_PLAYER).agg(c("_sb", "_cs").sum())
    return (
        player.join(delta, on=_PLAYER, how="left")
        .with_columns(sb=c("sb") + c("_sb").fill_null(0), cs=c("cs") + c("_cs").fill_null(0))
        .drop("_sb", "_cs")
    )


def _ncaa_at_bat() -> pl.Expr:
    """Count an at bat from the normalized play description and sacrifice type."""
    kind, sac = c("play_type"), c("sac_type").fill_null("").str.strip_chars()
    text = c("description").fill_null("")
    # the parser leaves this one an "out"; a bare "out at first" stays out too, since it is as often a runner's
    interference = (kind == "out") & text.str.contains(r"\bout on batter's interference\b")
    pa = kind.is_in(list(_NCAA_PA)) | interference
    return pa & ~kind.is_in(["walk", "hit_by_pitch"]) & (sac == "")


def ncaa_baseball_box(pbp: pl.DataFrame) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Team and batter box from an ``ncaa_baseball_pbp`` release frame.

    Secondary steal clauses require an exact Last,First token seen for a unique
    surname on that team in the game. Hyphens and apostrophes are supported.
    Dotted initials and space-separated surnames are left unattributed.

    Args:
        pbp: Plays of one or more games.

    Returns:
        ``(team, player)``: ``team_id`` is the school name, ``player_id`` the folded last name.
    """
    p = pbp.rename({"contest_id": "game_id", "batting": "team_id"}).filter(c("team_id").is_not_null())
    p = p.with_columns(description=_runner_text())
    kind, sac = c("play_type"), c("sac_type").fill_null("").str.strip_chars()
    text = c("description").fill_null("")
    count = {
        "ab": _n(_ncaa_at_bat()),
        "h": _n(kind.is_in(["single", "double", "triple", "home_run"])),
        "2b": _n(kind == "double"),
        "3b": _n(kind == "triple"),
        "hr": _n(kind == "home_run"),
        "rbi": c("rbi").sum(),
        "bb": _n(kind == "walk"),
        "hbp": _n(kind == "hit_by_pitch"),
        "k": _n(kind == "strikeout"),
        "sf": _n(sac.str.contains("(?i)fly|sf")),
        "sh": _n(sac.str.contains("(?i)bunt|sac_hit|sh")),
        "sb": text.str.count_matches(r"stole (?:second|third|home)").cast(pl.Int64).sum(),
        "cs": text.str.count_matches("caught stealing").cast(pl.Int64).sum(),
    }
    team = p.group_by(_TEAM).agg(**count, r=c("runs_scored").sum())
    # Start with the row's subject, then account for runners in later clauses.
    own = {
        **count,
        "sb": _n(kind == "stolen_base"),
        "cs": _n(kind.is_in(["out", "caught_stealing"]) & text.str.contains("caught stealing")),
    }
    named = p.with_columns(player_id=_surname(c("batter"))).filter(c("player_id").is_not_null())
    runs = (
        p.explode("scoring_runners", empty_as_null=False)
        .select(*_TEAM, player_id=_surname(c("scoring_runners")))
        .drop_nulls()
        .group_by(_PLAYER)
        .agg(r=pl.len().cast(pl.Int64))
    )
    player = named.group_by(_PLAYER).agg(**own).join(runs, on=_PLAYER, how="full", coalesce=True).fill_null(0)
    return team, _secondary_steals(named, player)


def align_ncaa_suffixes(
    plays: pl.DataFrame, stats: pl.DataFrame, rebuilt: pl.DataFrame, official: pl.DataFrame
) -> pl.DataFrame:
    """Match a unique scorer spelling to the official batter without using any counts.

    For example, the plays write SmithIII,John for John Smith III. Refuse
    collisions in either source, including an existing row under the other key.
    A partial name or a match on a different team is not enough.
    """
    batting = stats.filter(c("category") == "batting").rename({"contest_id": "game_id"})
    total = c("position").is_null() & c("number").is_null()
    teams = _school_keys(batting.filter(total))
    names = (
        batting.filter(~total)
        .join(teams, on=["game_id", "team_id"])
        .select("game_id", team_id="school", name=_fold(c("name")))
    )
    # Keep suffix-free peers in the ambiguity test. Two different players
    # called Smith and Smith III on one side must never borrow each other's line.
    base = c("name").str.replace(r"\s+(?:jr|sr|ii|iii|iv|v|vi)\.?$", "")
    candidates = (
        names.with_columns(base=base, target=_surname(c("name")))
        .with_columns(family=c("base").str.extract(r"^\S+\s+([\p{L}'-]+)$"))
        .filter((pl.len().over(*_TEAM, "family") == 1) & (c("base") != c("name")))
        .with_columns(
            given=c("base").str.extract(r"^([\p{L}'-]+)\s"),
            suffix=c("name").str.extract(r"\s+(jr|sr|ii|iii|iv|v|vi)\.?$"),
        )
        .select(
            *_TEAM,
            "target",
            token=pl.concat_list(
                pl.concat_str("family", "suffix", pl.lit(","), "given"),
                pl.concat_str("family", pl.lit(","), "given"),
            ),
        )
        .explode("token", empty_as_null=False)
    )
    # Runs enter the same surname aggregate, including runners who never
    # batted. Require one identity across both role sets and an actual batter.
    batters = plays.select(game_id="contest_id", team_id="batting", raw="batter").unique()
    runners = (
        plays.select(game_id="contest_id", team_id="batting", raw="scoring_runners")
        .explode("raw", empty_as_null=False)
        .drop_nulls("raw")
        .unique()
    )
    seen = (
        pl.concat(
            [batters.with_columns(batted=pl.lit(True)), runners.with_columns(batted=pl.lit(False))],
            how="vertical_relaxed",
        )
        .with_columns(player_id=_surname(c("raw")), token=_fold(c("raw")).str.replace(r",\s+", ","))
        .group_by(_PLAYER)
        .agg(batted=c("batted").any(), identities=c("token").n_unique(), token=c("token").first())
        .filter(c("batted") & (c("identities") == 1))
    )
    mapping = (
        seen.join(candidates, on=[*_TEAM, "token"])
        .filter(c("player_id") != c("target"))
        .join(official, on=_PLAYER, how="anti")
        .join(official.select(*_TEAM, target="player_id"), on=[*_TEAM, "target"], how="semi")
        .join(rebuilt.select(*_TEAM, target="player_id"), on=[*_TEAM, "target"], how="anti")
        .filter((pl.len().over(_PLAYER) == 1) & (pl.len().over(*_TEAM, "target") == 1))
        .select(*_PLAYER, "target")
    )
    if mapping.is_empty():
        return rebuilt
    return (
        rebuilt.join(mapping, on=_PLAYER, how="left", validate="m:1", maintain_order="left")
        .with_columns(player_id=pl.coalesce("target", "player_id"))
        .drop("target")
    )


def _school_keys(totals: pl.DataFrame) -> pl.DataFrame:
    """Never multiply player lines or assign one side to two schools in a partial capture."""
    keys = totals.select("game_id", "team_id", school="name").unique()
    return keys.filter(
        (pl.len().over("game_id", "team_id") == 1)
        & (pl.len().over("game_id", "school") == 1)
        & c("school").str.strip_chars().ne("")
    )


def _batting_value(stats: pl.DataFrame, field: str) -> pl.Expr:
    """Accept complete counts only. A numeric prefix is insufficient evidence."""
    if field not in stats.columns:
        return pl.lit(None, pl.Int64)
    raw = c(field).cast(pl.String).str.strip_chars()
    return pl.when(raw.str.contains(r"^[0-9]+$")).then(raw.cast(pl.Int64, strict=False))


def ncaa_baseball_official_box(stats: pl.DataFrame) -> tuple[pl.DataFrame, pl.DataFrame]:
    """The individual stats page's batting lines on the keys of :func:`ncaa_baseball_box`.

    The page ends each side with a team line named after the school. Two teammates with one last name cannot
    be told apart in the plays, so both are left out of the player frame.

    Args:
        stats: ``ncaa_baseball_player_stats`` release frame.

    Returns:
        ``(team, player)``.
    """
    # A season's file carries only the columns its pages had (2014 has no sf/sh/cs): a missing one stays null.
    num = [_batting_value(stats, k).alias(s) for s, k in NCAA_BATTING.items()]
    b = stats.filter(c("category") == "batting").rename({"contest_id": "game_id"})
    total = c("position").is_null() & c("number").is_null()
    totals = b.filter(total)
    team = totals.select("game_id", team_id=c("name"), *num)
    player = (
        b.filter(~total)
        .join(_school_keys(totals), on=["game_id", "team_id"], validate="m:1")
        .select("game_id", c("school").alias("team_id"), _surname(c("name")).alias("player_id"), *num)
        .filter(c("player_id").is_not_null() & (pl.len().over(_PLAYER) == 1))
    )
    return team, player
