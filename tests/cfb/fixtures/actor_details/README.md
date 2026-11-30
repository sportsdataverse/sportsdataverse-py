<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Actor jersey and position captures](#actor-jersey-and-position-captures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Actor jersey and position captures

Real ESPN college-football captures for `tests/cfb/test_cfb_actor_details.py`, which also reads `../summary_401856682.json`
with `../participants_401856682.json`, `../summary_401752671_trimmed.json.gz`, `../summary_401752844.json` and
`../summary_401754579.json` with `../qb_hurry/game_roster_401754579.json.gz`.

- **Source:** `cfbfastR-cfb-raw` at `b9af46f673` (the files below last changed in `b598a0f3c0`, 2026-07-29); copied
  2026-11-30.
  - `cfb/json/raw/<game_id>.json`, the summary
    (`https://site.api.espn.com/apis/site/v2/sports/football/college-football/summary?event=<game_id>`).
  - `cfb/game_rosters/json/<game_id>.json`, the game roster.
  - `cfb/play_participants/json/<game_id>.json`, the wide per-play participants frame.
- **Form:**
  - `<game_id>_trimmed.json.gz`: the `trimmed` form of `../README.md`. The summary is reduced to `boxscore`, `drives`,
    `gameInfo`, `header`, `pickcenter` and `scoringPlays`, with the whole game kept and gzip mtime 0.
  - `roster_<game_id>.json.gz`: the roster rows cut to `athlete_id`, `team_id`, `full_name`, `last_name`, `jersey` and
    `position_href`.
  - `participants_401752844.json.gz`: `{"data": [...]}` cut to `game_id`, `play_id` and the scalar
    `{type}_player_name` / `_player_id` / `_position_id` columns. This 2025 capture predates the `_position_id`
    columns, so it has none.
- **Selection:**
  - 401752766 (Texas @ Georgia, 2025, `#N F.Last` text): three fair catches by "#1 Z.Branch" (a kickoff and two
    punts). The participants feed omits the returner on a fair catch, and the name tiers miss that player, so the id
    comes from the jersey and surname on the roster.
  - 401752738 (Tennessee @ Alabama, 2025, ESPN-plain text): "Conor Talty kickoff for 40 yds fair catch by Peyton Lewis
    at the TENN 2", a kickoff fair catcher the returner regex did not name.
  - `participants_401752844.json.gz` (Iowa @ Rutgers, 2025, `Last,First` text: "Patel,Jai field goal attempt"): the
    ids that slot needs to take its jersey from the box score.
