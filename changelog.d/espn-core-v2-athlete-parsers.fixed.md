- **ESPN:** `espn_<league>_player_career_stats`, `_player_eventlog` and `_season_type_leaders` parse to real rows,
  not an empty frame: one row per stat (`parse_athlete_career_stats`), per game (`parse_athlete_eventlog`) and per
  category and leader (`parse_core_leaders`, with `season` and `season_type`). (#1520)
- **ESPN:** the eventlog example athlete is 3945274 (4239 answered 404), and the `injuries` returns table describes
  its rows as teams. (#1520)
