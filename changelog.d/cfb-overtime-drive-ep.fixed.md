- **CFB overtime EP:** an overtime snap outside a two-point shootout takes its EP from the overtime drive model,
  P(TD) x 7 + P(FG) x 3 at its own down, distance and yards to goal (`ot_drive_ep`, 4.67 from the 25), in the ESPN
  processor and `add_ep_wp`; the clockless EP model read about 1.6, so an overtime TD's EPA ran about 3 high. (#1657)
- **CFB overtime EPA:** an overtime possession that ends without points ends at 0 (an interception's EPA is
  minus its start EP), and a new possession starts from the 25 with no gap to the last one's end. (#1657)
- **Validation:** `validate_game(source="ncaa")` checks six EP / WP rules on an `add_ep_wp` frame (EP and WP
  ranges, the touchdown end, home WP continuity); the other seven stay not applicable, each with its reason. (#1657)
