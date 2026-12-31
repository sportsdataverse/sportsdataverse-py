<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [NBA player seasons for the Basketball-Reference id tests](#nba-player-seasons-for-the-basketball-reference-id-tests)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# NBA player seasons for the Basketball-Reference id tests

`player_seasons.csv`: 272 players of the published `nba_stats_player_game_logs` files (seasons 1997 to 2027,
<https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_player_game_logs>, read 2026-12-31).
One row per nba.com player id: the last name in the files, the first and last season (named by the year it ends) and
the number of games.

Kept: every player whose Basketball-Reference id shares its letters with another player's in the files, every player
the bundled list leaves without an id or gives an id its source had twice, and the 20 players who first played in
2024-25 and are not in the list. Nothing here comes from Basketball-Reference.
