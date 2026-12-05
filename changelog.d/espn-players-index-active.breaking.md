- **ESPN:** a Core v2 "query param not supported" HTTP 400 (`espn_<league>_players_index(active=True)` in those 30
  leagues) raises `ValueError`, like any bad request; it was `NoDataError`. (#1526)
