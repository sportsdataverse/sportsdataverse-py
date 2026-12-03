- **Soccer, cricket:** `espn_<league>_summary(return_as_pandas=True)` now returns a dict of pandas DataFrames, as
  documented; it returned polars frames. `parse_soccer_summary` and `parse_cricket_summary` convert every
  section of the dict, not only a single requested section. (#1479)
