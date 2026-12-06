- **NBA:** `nba_possessions_canonical` adds `first_shot_type`, the offense's first field-goal attempt in the classes the
  current NCAA release uses (an alley-oop is a `Dunk`, a tip-in a `Layup`), so the NBA, WNBA and NCAA possession views
  share it; null where the release's `seconds_to_first_shot` is but on a few possessions a season. (#1572)
