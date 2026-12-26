# Soccer team expected goals from a box score

Read by `tests/soccer/test_soccer_team_xg.py`. ESPN's data only, captured 2026-12-26.

- `summaries.json`: `boxscore.teams` of three real matches from
  `site.api.espn.com/apis/site/v2/sports/soccer/{league}/summary?event={id}`: 723387 (`usa.usl.l1`, Union Omaha 3-0
  Spokane Velocity), 726821 (`usa.1`, a penalty that was not scored) and 727020 (`usa.1`, every count is zero).
- `fit_matches.parquet`: one row per team and match of the Premier League, La Liga, the Bundesliga, Serie A and Ligue 1,
  2022-23 and 2023-24 (7,148 rows): goals, own goals taken out, shots, shots on target, penalties taken and scored.
  Written from `matches()` in `tools/fit_soccer_team_xg.py`, which fetches the same endpoint.
