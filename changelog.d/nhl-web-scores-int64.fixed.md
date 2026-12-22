- **NHL:** the api-web parsers return `home_team_score` / `away_team_score` as Int64 (nullable in pandas) when some
  games are unplayed; one unplayed game turned the whole column into floats. (#1769)
