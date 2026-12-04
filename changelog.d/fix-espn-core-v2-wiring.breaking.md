- **ESPN:** `espn_<league>_player_injuries` takes a required `season` and requests
  `/seasons/{season}/athletes/{athlete_id}/injuries`; the unseasoned path answered 404, so the
  wrapper returned an empty frame. It now returns one row per injury. (#1484)
