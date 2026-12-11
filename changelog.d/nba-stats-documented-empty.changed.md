- **NBA / WNBA / G League stats:** an empty response returns the endpoint's documented columns and dtypes, not a 0x0
  frame; `return_as_pandas=True` gives nullable `Int64` id columns on every path (was `int64`, or `float64` with a
  missing value); `nba_stats_zonedefenseteamleaders` keeps the `typeGrouping` echo as `type_grouping`. (#1614)
- **SIHF:** the docstrings note that `data.sihf.ch` has answered HTTP 403 without an SIHF access key since 2026-11-30.
  (#1614)
- **On3:** `on3_coaches_history` documents its 64 columns. (#1614)
