- **NBA:** `nba_possessions_canonical` adds `first_shot_type`, the offense's first field-goal attempt in the classes the
  current NCAA release uses (an alley-oop is a `Dunk`, a tip layup a `Layup`), so the NBA, WNBA and NCAA possession
  views share it; null exactly where the release's `seconds_to_first_shot` is (all but 1 of NBA 2026). (#1572)
