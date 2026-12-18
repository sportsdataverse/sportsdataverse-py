- **ESPN:** `event_competitor_record` reads `.../competitors/{id}/records`, the link ESPN publishes (`/record` is 404 in
  every league probed), and `coach_season` reads `seasons/{season}/coaches/{coach_id}`. (#1676)
- **ESPN:** `event_propbets` reaches ESPN's prop-bet route and `event_leaders` reads football and baseball games
  (basketball and hockey answer 400, documented); see Breaking for their new arguments and columns. (#1676)
- **ESPN:** nfl / cfb `season_qbr` default `group_id` to 9 / 80 (the route is 404 without a group), and `athlete_bio`
  moved from Site v2 (404) to Web v3. (#1676)
- **ESPN:** `athlete_awards` returns every award `$ref` link (`limit`, not ESPN's 25-row page) with a working example
  id, and `athlete_vs_athlete` documents its MLB batter-versus-pitcher example. (#1676)
