- **Unrivaled:** the parsed `unrivaled_standings()` raises `NoDataError` for a season that the site does not show. The
  site sends its one table for any `season`, so a request for 2025 gave the table of 2026. (#2096)
