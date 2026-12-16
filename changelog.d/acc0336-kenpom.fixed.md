- **KenPom:** `kenpom_win_probability` returns `winprob_dataset`, `game_data` and `runs` (port of hoopR `kp_winprob()`,
  parsed from the page's embedded script; it returned `{}`), with the same dtypes for every game. (#1676)
- **KenPom:** the depth chart's `number` is text, like every jersey. `kenpom_game_attributes`' example uses a slug
  KenPom serves, so its capture was redone; six captures whose live columns changed were refreshed, and every page's
  logged-in bar is redacted. (#1676)
- **KenPom:** the `kenpom_efficiency` docs say that `off_rating_adjusted_rk`, `def_rating_adjusted_rk` and
  `tempo_adjusted_rk` hold the margin over the Division I average, and that the rank is in the `*_rk_rk` column. (#1676)
- **KenPom:** box-score pairs such as `fd_s` now use a plain hyphen (`4-2`); KenPom's non-breaking hyphen (U+2011) is
  replaced in every text column of the parsed tables. (#1676)
