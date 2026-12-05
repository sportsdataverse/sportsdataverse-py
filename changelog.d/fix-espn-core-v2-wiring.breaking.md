- **ESPN:** `espn_<league>_player_injuries` takes a required `season` and requests
  `/seasons/{season}/athletes/{athlete_id}/injuries`; the unseasoned path answered 404 (a `NoDataError`).
  It returns one row per report ESPN currently lists and takes `limit` and `page`. (#1484)
- **ESPN:** `espn_<league>_teams_core` names its team URL column `$ref`, not `team_$ref`, adds
  `count` and `page_count`. (#1484)
