- **KenPom:** `kenpom_win_probability` returns `winprob_dataset`, `game_data` and `runs` (port of hoopR `kp_winprob()`,
  parsed from the page's embedded script; it returned `{}`), with the same dtypes for every game. The depth chart's
  `number` is text, like every jersey. `kenpom_game_attributes`' example uses a slug KenPom serves, so its capture was
  redone; six captures whose live columns changed were refreshed, and every page's logged-in bar is redacted.
