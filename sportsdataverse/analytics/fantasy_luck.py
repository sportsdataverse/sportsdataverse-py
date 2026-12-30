"""Fantasy luck and playoff odds for a head-to-head points league on ESPN or Sleeper.

Read a league with :func:`espn_fantasy_season` or :func:`sleeper_fantasy_season`, then pass it to
:func:`fantasy_luck` (who won more than their scores deserved) or :func:`fantasy_playoff_odds` (who makes
the playoffs from here). Both functions work on the league already read and make no request.

**Expected wins.** A team's expected wins in a week are the share of the other teams it outscored: the top
score of ten is worth 1.0, the fifth-best 5/9. Actual wins minus the season's sum is luck, all of it from
who a team happened to play.

**Playoff odds.** Each remaining regular-season week is played ``n_sims`` times and each finished season is
seeded by the league's own tie-break rule. A score is a normal draw. Its spread is the league's pooled
week-to-week spread; its center is the team's scoring average, pulled toward the league average by the
share of the gap that ``played`` weeks of that spread would produce by chance (empirical Bayes), and
redrawn in every season for what is still unknown about it. Nothing is tuned by hand.

Records are counted from the weekly scores. A score corrected after its week can leave the platform's own
standings a game apart from them.

What it leaves out: injuries, byes, trades and lineups, and the points already scored in a week still being
played (that week is simulated whole).

Example:
    Quick start::

        from sportsdataverse.analytics.fantasy_luck import (
            fantasy_luck,
            fantasy_playoff_odds,
            sleeper_fantasy_season,
        )

        league = sleeper_fantasy_season("289646328504385536")
        fantasy_luck(league).select("team_name", "wins", "expected_wins", "luck")
        fantasy_playoff_odds(league, seed=1).select("team_name", "playoff_odds")
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import numpy as np
import polars as pl

from sportsdataverse.errors import NoDataError

if TYPE_CHECKING:
    import pandas as pd
    from numpy.typing import NDArray

__all__ = [
    "GAMES_SCHEMA",
    "LUCK_SCHEMA",
    "ODDS_SCHEMA",
    "FantasySeason",
    "espn_fantasy_season",
    "fantasy_luck",
    "fantasy_playoff_odds",
    "parse_espn_fantasy_season",
    "parse_sleeper_fantasy_season",
    "sleeper_fantasy_season",
]

#: ``FantasySeason.games``: one row per team per regular-season week. ``result`` is 1 / 0.5 / 0 (null on a
#: bye and before the week is final).
GAMES_SCHEMA: dict[str, pl.DataType] = {
    "week": pl.Int64(),
    "team_id": pl.Int64(),
    "opponent_team_id": pl.Int64(),
    "points": pl.Float64(),
    "opponent_points": pl.Float64(),
    "result": pl.Float64(),
    "is_final": pl.Boolean(),
}

_TEAMS_SCHEMA: dict[str, pl.DataType] = {"team_id": pl.Int64(), "team_name": pl.Utf8()}

LUCK_SCHEMA: dict[str, pl.DataType] = {
    "team_id": pl.Int64(),
    "team_name": pl.Utf8(),
    "games": pl.Int64(),
    "wins": pl.Int64(),
    "losses": pl.Int64(),
    "ties": pl.Int64(),
    "median_wins": pl.Int64(),
    "median_losses": pl.Int64(),
    "median_ties": pl.Int64(),
    "points_for": pl.Float64(),
    "points_against": pl.Float64(),
    "expected_wins": pl.Float64(),
    "luck": pl.Float64(),
}

ODDS_SCHEMA: dict[str, pl.DataType] = {
    "team_id": pl.Int64(),
    "team_name": pl.Utf8(),
    "wins": pl.Float64(),
    "games_left": pl.Int64(),
    "projected_points": pl.Float64(),
    "projected_wins": pl.Float64(),
    "playoff_odds": pl.Float64(),
    "top_seed_odds": pl.Float64(),
    "average_seed": pl.Float64(),
}

#: the tie-break rules a season can be seeded by, after winning percentage
_TIEBREAKS = ("H2H_RECORD", "TOTAL_POINTS_SCORED")

_ESPN_SIDES = (("home", "away", "HOME"), ("away", "home", "AWAY"))


@dataclass(frozen=True)
class FantasySeason:
    """One league's regular season, in the shape :func:`fantasy_luck` and :func:`fantasy_playoff_odds` read.

    Attributes:
        games: One row per team per regular-season week (:data:`GAMES_SCHEMA`).
        teams: One row per team: ``team_id``, ``team_name``.
        playoff_teams: Teams that make the playoffs; 0 when the league has none or has not set it.
        tiebreak: What separates teams with the same winning percentage: ``H2H_RECORD`` or
            ``TOTAL_POINTS_SCORED``. Another ESPN rule keeps its own name, and the odds refuse it.
        median_game: Every team also plays the league's median score each week.
        divisions: Number of divisions. The odds refuse a league with more than one.
    """

    games: pl.DataFrame
    teams: pl.DataFrame
    playoff_teams: int
    tiebreak: str
    median_game: bool = False
    divisions: int = 1


def _points(value: object) -> float | None:
    """A JSON number as a float; anything else as null."""
    return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else None


def parse_espn_fantasy_season(raw: Mapping[str, Any]) -> FantasySeason:
    """Read an ESPN fantasy league payload into a :class:`FantasySeason`.

    A league that started late keeps its earlier matchups as undecided 0-0 rows. Those weeks are dropped:
    only undecided weeks after the last decided one are still to play.

    Args:
        raw: The league JSON with the ``mMatchupScore``, ``mSettings`` and ``mTeam`` views, as
            :func:`espn_fantasy_season` requests it.

    Returns:
        The league's regular season.

    Raises:
        ValueError: The league does not play head-to-head for points (category, roto and season-points
            leagues have no weekly score to compare).
        NoDataError: The payload has no schedule yet.

    Example:
        Quick start::

            from sportsdataverse.analytics.fantasy_luck import parse_espn_fantasy_season
            from sportsdataverse.providers.espn_fantasy import espn_fantasy_league_matchups

            raw = espn_fantasy_league_matchups(
                game="ffl",
                season=2026,
                league_id=557722070,
                return_parsed=False,
                params={"view": ["mMatchupScore", "mSettings", "mTeam"]},
            )
            league = parse_espn_fantasy_season(raw)
    """
    settings = raw.get("settings") or {}
    scoring = (settings.get("scoringSettings") or {}).get("scoringType")
    if scoring != "H2H_POINTS":
        raise ValueError(f"only head-to-head points leagues have a weekly score to compare; scoringType is {scoring!r}")
    schedule = settings.get("scheduleSettings") or {}
    last_week = int(schedule.get("matchupPeriodCount") or 0)
    matchups = [m for m in raw.get("schedule") or [] if m["matchupPeriodId"] <= last_week]
    if not matchups:
        raise NoDataError("the ESPN league has no regular-season schedule yet")

    decided = {m["matchupPeriodId"] for m in matchups if m.get("winner") in ("HOME", "AWAY", "TIE")}
    # Compare scores over complete weeks. A single final pairing must not turn
    # the remaining live scores into observations or count a simulated week twice.
    incomplete = {
        m["matchupPeriodId"]
        for m in matchups
        if m.get("home")
        and m.get("away")
        and (
            m.get("winner") not in ("HOME", "AWAY", "TIE")
            or _points(m["home"].get("totalPoints")) is None
            or _points(m["away"].get("totalPoints")) is None
        )
    }
    rows = []
    for m in matchups:
        week, winner = m["matchupPeriodId"], m.get("winner")
        if week not in decided and decided and week < max(decided):
            continue
        for side, other, won in _ESPN_SIDES:
            if not m.get(side):
                continue
            mine, theirs = m[side], m.get(other) or {}
            final = week in decided and week not in incomplete
            result = None if not theirs or not final else 0.5 if winner == "TIE" else float(winner == won)
            rows.append(
                {
                    "week": week,
                    "team_id": mine["teamId"],
                    "opponent_team_id": theirs.get("teamId"),
                    "points": _points(mine.get("totalPoints")) if final else None,
                    "opponent_points": _points(theirs.get("totalPoints")) if final else None,
                    "result": result,
                    "is_final": final,
                }
            )
    teams = [{"team_id": t["id"], "team_name": t.get("name")} for t in raw.get("teams") or []]
    return FantasySeason(
        games=pl.DataFrame(rows, schema=GAMES_SCHEMA).sort("week", "team_id"),
        teams=pl.DataFrame(teams, schema=_TEAMS_SCHEMA).sort("team_id"),
        playoff_teams=int(schedule.get("playoffTeamCount") or 0),
        tiebreak=str(schedule.get("playoffSeedingRule")),
        divisions=max(len(schedule.get("divisions") or []), 1),
    )


def parse_sleeper_fantasy_season(
    league: Mapping[str, Any],
    rosters: Sequence[Mapping[str, Any]],
    users: Sequence[Mapping[str, Any]],
    matchups: Mapping[int, Sequence[Mapping[str, Any]]],
) -> FantasySeason:
    """Read Sleeper league payloads into a :class:`FantasySeason`.

    Sleeper seeds by record, then points for. A week is final once the league's ``last_scored_leg`` reaches
    it. Weeks before the league's ``start_week`` are dropped, unless the official records count them.

    Args:
        league: The ``/league/{id}`` JSON.
        rosters: The ``/league/{id}/rosters`` JSON.
        users: The ``/league/{id}/users`` JSON (team names).
        matchups: Week number -> the ``/league/{id}/matchups/{week}`` JSON.

    Returns:
        The league's regular season.

    Raises:
        NoDataError: No week has a matchup.

    Example:
        Quick start::

            from sportsdataverse.analytics.fantasy_luck import parse_sleeper_fantasy_season
            from sportsdataverse.nfl import sleeper_league, sleeper_matchups, sleeper_rosters, sleeper_users

            lid = "289646328504385536"
            season = parse_sleeper_fantasy_season(
                sleeper_league(lid, return_parsed=False),
                sleeper_rosters(lid, return_parsed=False),
                sleeper_users(lid, return_parsed=False),
                {w: sleeper_matchups(lid, str(w), return_parsed=False) for w in range(1, 14)},
            )
    """
    settings = league.get("settings") or {}
    scored = int(settings.get("last_scored_leg") or 0)
    playoff_start = int(settings.get("playoff_week_start") or 0)
    median_game = bool(settings.get("league_average_match"))
    weeks = [week for week in sorted(matchups) if not playoff_start or week < playoff_start]
    # start_week can be later than the first week that counted, so the records have the last word
    records = [sum(int((r.get("settings") or {}).get(k) or 0) for k in ("wins", "losses", "ties")) for r in rosters]
    counted = max(records, default=0) // (2 if median_game else 1)
    last_final = max((week for week in weeks if week <= scored), default=0)
    first = int(settings.get("start_week") or 1)
    if counted:
        first = min(first, last_final - counted + 1)
    rows = []
    for week in weeks:
        if week < first:
            continue
        teams_in_week = matchups[week]
        final = week <= scored
        # a commissioner's override replaces the scored total
        points = {
            m["roster_id"]: _points(m["custom_points"] if m.get("custom_points") is not None else m.get("points"))
            for m in teams_in_week
        }
        pairs: dict[int, list[int]] = {}
        for m in teams_in_week:
            if m.get("matchup_id") is not None:
                pairs.setdefault(m["matchup_id"], []).append(m["roster_id"])
        opponent = {a: b for pair in pairs.values() if len(pair) == 2 for a, b in (pair, pair[::-1])}
        for team, scored_points in points.items():
            other = opponent.get(team)
            mine = scored_points if final else None
            theirs = points.get(other) if final and other is not None else None
            rows.append(
                {
                    "week": week,
                    "team_id": team,
                    "opponent_team_id": other,
                    "points": mine,
                    "opponent_points": theirs,
                    "result": None if mine is None or theirs is None else float(np.sign(mine - theirs) + 1) / 2,
                    "is_final": final,
                }
            )
    if not rows:
        raise NoDataError("the Sleeper league has no regular-season matchups yet")
    names = {u["user_id"]: (u.get("metadata") or {}).get("team_name") or u.get("display_name") for u in users}
    teams = [{"team_id": r["roster_id"], "team_name": names.get(r.get("owner_id"))} for r in rosters]
    return FantasySeason(
        games=pl.DataFrame(rows, schema=GAMES_SCHEMA).sort("week", "team_id"),
        teams=pl.DataFrame(teams, schema=_TEAMS_SCHEMA).sort("team_id"),
        playoff_teams=int(settings.get("playoff_teams") or 0) if playoff_start else 0,
        tiebreak="TOTAL_POINTS_SCORED",
        median_game=median_game,
        divisions=max(int(settings.get("divisions") or 0), 1),
    )


def espn_fantasy_season(game: str, season: int, league_id: int, **kwargs: Any) -> FantasySeason:
    """Fetch a public ESPN fantasy league's regular season (one request).

    Args:
        game: ``ffl`` (football), ``fba`` (men's basketball), ``flb`` (baseball), ``fhl`` (hockey) or
            ``wfba`` (women's basketball).
        season: ESPN's season id: the start year for ``ffl`` (2026 = the fall 2026 season), the end year for
            ``fba`` and ``fhl`` (2026-27 = 2027).
        league_id: Public league id, the ``leagueId`` in the league page's URL.
        **kwargs: Forwarded to the HTTP getter.

    Returns:
        The league's regular season.

    Raises:
        ValueError: The league does not play head-to-head for points, or ``game`` is unknown.
        NoDataError: No such league, or it has no schedule yet.
        AssetFetchError: The fetch failed, or the league is private (HTTP 401).

    Example:
        Quick start::

            from sportsdataverse.analytics.fantasy_luck import espn_fantasy_season, fantasy_luck

            league = espn_fantasy_season("ffl", 2026, 557722070)
            fantasy_luck(league)
    """
    from sportsdataverse.providers.espn_fantasy.espn_fantasy import espn_fantasy_league_matchups

    raw = espn_fantasy_league_matchups(
        game=game,
        season=season,
        league_id=league_id,
        return_parsed=False,
        params={"view": ["mMatchupScore", "mSettings", "mTeam"]},
        **kwargs,
    )
    return parse_espn_fantasy_season(raw)


def sleeper_fantasy_season(league_id: str, **kwargs: Any) -> FantasySeason:
    """Fetch a Sleeper league's regular season (three requests, plus one per week).

    Args:
        league_id: Sleeper league id, the number in the league page's URL.
        **kwargs: Forwarded to the HTTP getter.

    Returns:
        The league's regular season. A league with no playoffs set is read through its last scored week.

    Raises:
        NoDataError: No such league, or it has no matchups yet.
        AssetFetchError: A fetch failed.

    Example:
        Quick start::

            from sportsdataverse.analytics.fantasy_luck import fantasy_playoff_odds, sleeper_fantasy_season

            league = sleeper_fantasy_season("289646328504385536")
            fantasy_playoff_odds(league, seed=1)
    """
    from sportsdataverse.nfl.sleeper import sleeper_league, sleeper_matchups, sleeper_rosters, sleeper_users

    league: Any = sleeper_league(league_id, return_parsed=False, **kwargs)
    rosters: Any = sleeper_rosters(league_id, return_parsed=False, **kwargs)
    users: Any = sleeper_users(league_id, return_parsed=False, **kwargs)
    settings = league.get("settings") or {}
    last = int(settings.get("playoff_week_start") or 0) - 1
    if last < 0:
        last = int(settings.get("last_scored_leg") or 0)
    weeks: dict[int, Any] = {
        week: sleeper_matchups(league_id, str(week), return_parsed=False, **kwargs) for week in range(1, last + 1)
    }
    return parse_sleeper_fantasy_season(league, rosters, users, weeks)


def _final_games(league: FantasySeason) -> pl.DataFrame:
    """The finished weeks, with each team's expected wins and its result against the median."""
    final = league.games.filter(pl.col("is_final") & pl.col("points").is_not_null())
    if final.is_empty():
        raise NoDataError("no regular-season week is final yet")
    rank = pl.col("points").rank("average").over("week")
    others = pl.len().over("week") - 1
    median = pl.col("points").median().over("week")
    return final.with_columns(
        # the average rank counts a tied score as half a team outscored
        expected=(rank - 1) / others,
        median_result=((pl.col("points") - median).sign() + 1) / 2,
    )


def fantasy_luck(league: FantasySeason, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Expected wins and luck for every team in a head-to-head points league.

    Args:
        league: A league from :func:`espn_fantasy_season` or :func:`sleeper_fantasy_season`.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per team, luckiest first.

        |col_name |type |description |
        |:---|:---|:---|
        |team_id |integer |The team's id within this league. |
        |team_name |character |The team's name in the league. |
        |games |integer |Finished regular-season matchups. |
        |wins |integer |Head-to-head wins. |
        |losses |integer |Head-to-head losses. |
        |ties |integer |Head-to-head ties. |
        |median_wins |integer |Weeks above the league's median score; null unless the league plays the median. |
        |median_losses |integer |Weeks below the league's median score; null unless the league plays the median. |
        |median_ties |integer |Weeks level with the league's median score; null unless the league plays the median. |
        |points_for |double |Points scored in finished weeks. |
        |points_against |double |Points opponents scored in finished weeks. |
        |expected_wins |double |Sum over weeks of the share of other teams outscored. |
        |luck |double |Head-to-head wins, a tie as half, minus expected wins. |

    Raises:
        NoDataError: No regular-season week is final yet.

    Example:
        Quick start::

            from sportsdataverse.analytics.fantasy_luck import espn_fantasy_season, fantasy_luck

            luck = fantasy_luck(espn_fantasy_season("ffl", 2026, 557722070))
            luck.select("team_name", "wins", "expected_wins", "luck")
    """
    games = _final_games(league)
    met = pl.col("result").is_not_null()

    def median_count(value: float) -> pl.Expr:
        count = (pl.col("median_result") == value).sum() if league.median_game else pl.lit(None, pl.Int64)
        return count.cast(pl.Int64)

    out = (
        games.group_by("team_id")
        .agg(
            games=met.sum(),
            wins=(pl.col("result") == 1).sum(),
            losses=(pl.col("result") == 0).sum(),
            ties=(pl.col("result") == 0.5).sum(),
            median_wins=median_count(1),
            median_losses=median_count(0),
            median_ties=median_count(0.5),
            points_for=pl.col("points").sum(),
            points_against=pl.col("opponent_points").sum(),
            # a bye has no win to be lucky about
            expected_wins=pl.col("expected").filter(met).sum(),
            luck=(pl.col("result") - pl.col("expected")).sum(),
        )
        .join(league.teams, on="team_id", how="left")
        .select(pl.col(name).cast(dtype) for name, dtype in LUCK_SCHEMA.items())
        .sort("luck", "team_id", descending=[True, False])
    )
    return out.to_pandas() if return_as_pandas else out


def _seed(
    pct: NDArray[np.float64],
    points: NDArray[np.float64],
    h2h: NDArray[np.float64],
    met: NDArray[np.int64],
    use_h2h: bool,
) -> NDArray[np.int64]:
    """Seed (1 = best) of every team in every season: ``pct`` / ``points`` are (season, team).

    ESPN's head-to-head rule: among teams level on winning percentage the best record against the others is
    seeded, unless they have not all met equally often or that record is level too; then points for
    decides, and the process starts again for the next seed.
    """
    n_seasons, n_teams = pct.shape
    seeds = np.zeros((n_seasons, n_teams), dtype=np.int64)
    unseeded = np.ones((n_seasons, n_teams), dtype=bool)
    off_diagonal: NDArray[np.bool_] = ~np.eye(n_teams, dtype=bool)
    rows = np.arange(n_seasons)
    for seed in range(1, n_teams + 1):
        live = np.where(unseeded, pct, -np.inf)
        tied = live >= live.max(axis=1, keepdims=True) - 1e-9
        if use_h2h:
            pairs = tied[:, :, None] & tied[:, None, :] & off_diagonal
            most = np.where(pairs, met, -1).max(axis=(1, 2))
            least = np.where(pairs, met, np.iinfo(np.int64).max).min(axis=(1, 2))
            record = np.where(tied, (h2h * pairs).sum(axis=2), -np.inf)
            best = record >= record.max(axis=1, keepdims=True) - 1e-9
            tied = np.where((most == least)[:, None], tied & best, tied)
        pick = np.where(tied, points, -np.inf).argmax(axis=1)
        seeds[rows, pick] = seed
        unseeded[rows, pick] = False
    return seeds


def _scoring(scores: pl.DataFrame, ids: Sequence[int]) -> tuple[NDArray[np.float64], NDArray[np.float64], float]:
    """Each team's scoring level, the uncertainty left in it, and the league's week-to-week spread."""
    by_team = scores.group_by("team_id").agg(n=pl.len(), mean=pl.col("points").mean(), var=pl.col("points").var())
    by_team = pl.DataFrame({"team_id": ids}, schema={"team_id": pl.Int64}).join(by_team, on="team_id", how="left")
    if by_team["n"].null_count() or int(by_team["n"].min()) < 2:
        raise ValueError("playoff odds need at least two finished weeks from every team")
    n = by_team["n"].to_numpy().astype(float)
    mean = by_team["mean"].to_numpy().astype(float)
    spread2 = float(((n - 1) * by_team["var"].to_numpy()).sum() / (n - 1).sum())
    noise = spread2 / n
    talent = max(float(mean.var(ddof=1) - noise.mean()), 0.0)
    keep = talent / (talent + noise) if spread2 > 0 else np.ones_like(n)
    return mean.mean() + keep * (mean - mean.mean()), np.sqrt(keep * noise), float(np.sqrt(spread2))


def _check_seedable(league: FantasySeason) -> None:
    """Raise for a league whose playoff order the simulation cannot reproduce."""
    if league.playoff_teams < 1:
        raise ValueError("the league has no playoffs set")
    if league.divisions > 1:
        raise ValueError(f"leagues with divisions are not supported; this one has {league.divisions}")
    if league.tiebreak not in _TIEBREAKS:
        raise ValueError(f"tie-break must be one of {_TIEBREAKS}; the league uses {league.tiebreak!r}")


def fantasy_playoff_odds(
    league: FantasySeason,
    *,
    n_sims: int = 10_000,
    seed: int | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Playoff odds for every team, by playing out the rest of the regular season ``n_sims`` times.

    See the module notes for the scoring model. After the last regular-season week the odds are 0 or 1.

    Args:
        league: A league from :func:`espn_fantasy_season` or :func:`sleeper_fantasy_season`.
        n_sims: Seasons to simulate. At 10,000 an odds figure is good to about one percentage point.
        seed: Random seed; the same seed gives the same table.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per team, best odds first.

        |col_name |type |description |
        |:---|:---|:---|
        |team_id |integer |The team's id within this league. |
        |team_name |character |The team's name in the league. |
        |wins |double |Wins so far, a tie as half, median games included where the league plays them. |
        |games_left |integer |Regular-season matchups still to finish. |
        |projected_points |double |Points the model expects in one week. |
        |projected_wins |double |Average wins at the end of the regular season. |
        |playoff_odds |double |Share of simulated seasons in the playoffs. |
        |top_seed_odds |double |Share of simulated seasons finishing first. |
        |average_seed |double |Average finishing place in the regular season. |

    Raises:
        NoDataError: No regular-season week is final yet.
        ValueError: ``n_sims`` is below 1, a team has fewer than two finished weeks, the league has no
            playoffs set, it has divisions (their winners jump the order), or it breaks ties by a rule other
            than head-to-head record or total points.

    Example:
        Quick start::

            from sportsdataverse.analytics.fantasy_luck import espn_fantasy_season, fantasy_playoff_odds

            league = espn_fantasy_season("fba", 2027, 1535462463)
            fantasy_playoff_odds(league, seed=1).select("team_name", "playoff_odds", "average_seed")
    """
    if n_sims < 1:
        raise ValueError(f"n_sims must be at least 1; got {n_sims}")
    _check_seedable(league)

    final = _final_games(league)
    ids = league.teams["team_id"].to_list()
    index = {team: i for i, team in enumerate(ids)}
    level, level_sd, spread = _scoring(final, ids)
    n_teams = len(ids)

    wins = np.zeros(n_teams)
    played = np.zeros(n_teams)
    points = np.zeros(n_teams)
    h2h = np.zeros((n_teams, n_teams))
    met: NDArray[np.int64] = np.zeros((n_teams, n_teams), dtype=np.int64)
    for row in final.iter_rows(named=True):
        i = index[row["team_id"]]
        points[i] += row["points"]
        if row["result"] is not None:
            j = index[row["opponent_team_id"]]
            wins[i] += row["result"]
            played[i] += 1
            h2h[i, j] += row["result"]
            met[i, j] += 1
        if league.median_game:
            wins[i] += row["median_result"]
            played[i] += 1

    ahead = league.games.filter(~pl.col("is_final"))
    games_left: NDArray[np.int64] = np.zeros(n_teams, dtype=np.int64)
    rng = np.random.default_rng(seed)
    sim_wins = np.tile(wins, (n_sims, 1))
    sim_points = np.tile(points, (n_sims, 1))
    use_h2h = league.tiebreak == "H2H_RECORD"
    sim_h2h = np.tile(h2h, (n_sims, 1, 1)) if use_h2h else np.zeros((n_sims, 1, 1))
    levels = rng.normal(level, level_sd, size=(n_sims, n_teams))
    for _, week in ahead.group_by("week", maintain_order=True):
        scores: NDArray[np.float64] = rng.normal(levels, spread)
        sim_points += scores
        for team, opponent in week.select("team_id", "opponent_team_id").drop_nulls().iter_rows():
            i, j = index[team], index[opponent]
            won = scores[:, i] > scores[:, j]
            sim_wins[:, i] += won
            played[i] += 1
            games_left[i] += 1
            met[i, j] += 1
            if use_h2h:
                sim_h2h[:, i, j] += won
        if league.median_game:
            sim_wins += (np.sign(scores - np.median(scores, axis=1, keepdims=True)) + 1) / 2
            played += 1

    seeds = _seed(sim_wins / np.maximum(played, 1), sim_points, sim_h2h, met, use_h2h)
    out = pl.DataFrame(
        {
            "team_id": ids,
            "team_name": league.teams["team_name"],
            "wins": wins,
            "games_left": games_left,
            "projected_points": level,
            "projected_wins": sim_wins.mean(axis=0),
            "playoff_odds": (seeds <= league.playoff_teams).mean(axis=0),
            "top_seed_odds": (seeds == 1).mean(axis=0),
            "average_seed": seeds.mean(axis=0),
        },
        schema=ODDS_SCHEMA,
    ).sort("playoff_odds", "average_seed", "team_id", descending=[True, False, False])
    return out.to_pandas() if return_as_pandas else out
