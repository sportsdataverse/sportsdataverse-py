- **MLB:** `load_mlb_expected_stats`, `_expected_hr`, `_oaa`, `_catcher_framing`, `_xera`, `_stuff_plus` and
  `_command_plus` take a keyword-only `season_type="regular"` or `"postseason"`, which reads the
  `{stem}_postseason_{season}` assets; an unpublished season is skipped with a warning. (#1621)
- **MLB:** `load_mlb_oaa_direction` (baseballr parity) reads OAA split into `in` / `back` / `lateral`, with the same
  `season_type` keyword. Codegen: a `releases.yaml` loader may declare `season_types: {name: url}`. (#1621)
