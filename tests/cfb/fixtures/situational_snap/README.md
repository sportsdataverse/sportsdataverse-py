<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Situational stats at the snap (ACC-2026-0340 C17)](#situational-stats-at-the-snap-acc-2026-0340-c17)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Situational stats at the snap (ACC-2026-0340 C17)

`game_2025.parquet` is game 401752725 (Vanderbilt vs Utah State, 2025), cut on 2026-12-15 from the
sportsdataverse-data `espn_cfb_pbp` release asset `play_by_play_2025.parquet` (updated
2026-12-14T10:44Z): its 163 plays and the columns `cfb_situational_stats` reads, plus `homeTeamId`,
`awayTeamId`, `pos_team_id` and `def_pos_team_id`. One change: the release prints `pos_team` /
`def_pos_team` as the school name, so they are set from `pos_team_id` / `def_pos_team_id`, the ESPN ids
the in-pipeline `plays_frame` carries there.

It is the 2025 game with the most scrimmage snaps whose garbage-time call differs between the
after-play margin (`pos_score_diff`) and the snap margin (`pos_score_diff_start`) among those where both
teams' leading/tied/trailing split moves too (5 snaps change state). The leading/trailing pace split
cannot move on real data: the two margins differ only on a scoring play, which ends its drive, so it
never starts a within-drive interval.
