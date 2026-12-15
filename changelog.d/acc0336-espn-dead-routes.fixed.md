- **ESPN:** `event_competitor_record` reads `.../competitors/{id}/records`, the link ESPN publishes (`/record` is 404
  in every league), and `coach_season` reads `seasons/{season}/coaches/{coach_id}`.
- **ESPN:** `event_propbets` reads one sportsbook's `.../odds/{provider_id}/propBets` (new required `provider_id`);
  `event_leaders` parses with `parse_core_leaders` (football and baseball; basketball and hockey answer 400).
- **ESPN:** nfl / cfb `season_qbr` default `group_id` to 9 / 80 (404 without a group) and return one row per passer
  and stat; `athlete_vs_athlete` (MLB batter versus pitcher) returns one row per stat.
- **ESPN:** `athlete_bio` moved from Site v2 (404) to Web v3 and returns `team_history` and `awards` frames;
  `athlete_awards` fetches every award (`limit`) with a working example id.
