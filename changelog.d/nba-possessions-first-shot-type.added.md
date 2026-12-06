- **NBA:** `nba_possessions_canonical` adds `first_shot_type`, the offense's first field-goal attempt in the NCAA
  release's six classes (`Three Point Jumper` .. `Tip In`), so the NBA, WNBA and NCAA possession views share it;
  null exactly where the release's `seconds_to_first_shot` is (all but 1 of 278,368 NBA 2026 possessions). (#1572)
