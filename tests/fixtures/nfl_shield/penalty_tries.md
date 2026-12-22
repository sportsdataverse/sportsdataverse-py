<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Shield conversion penalty replay](#shield-conversion-penalty-replay)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Shield conversion penalty replay

The gzipped capture contains 39 rows of interest from 38 games in
sportsdataverse/nfl-raw at feda11c42dec. The input is a projection of real
driveChart plays with the original offensive team and drive boundaries.
For each game retain the team fields, season, week, summary team IDs,
drive sequence, team ID and play bounds. Keep the play before the first
reviewed key through two plays after the last key when available, excluding
deleted plays. Some games have only a partial chart.

The raw search over 7,598 game files selected a PENALTY or XP_KICK with XP
as the second prePlayByPlay token, a single stat 93 and no drive-range team.
The 31 reviewed 2003–25 regular and postseason conversions have an explicit
kick or conversion in the description or type. On each of those plays the
scoring team, XP board, next credited try team and archived possession agree.
The remaining eight controls cover five between-down notices, a stub, a
preseason play and the 1999 penalty handled downstream in nfl-data #137.

For each reviewed key the oracle tuple is posteam, yardline_100,
extra_point_attempt and two_point_attempt from the corresponding
[seasonal play-by-play release](https://github.com/nflverse/nflverse-data/releases/tag/pbp),
© nflverse contributors, [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
Join on game_id and play_id. Keep each penalty at its original spot, including
both canceled Miami kicks preceding a successful two-point conversion in
2015_13_BAL_MIA. A defensive two-point return mentioned in the second kick
description is not the offense's choice.
