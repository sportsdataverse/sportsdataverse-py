<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Situational stats at the snap (ACC-2026-0340 C17)](#situational-stats-at-the-snap-acc-2026-0340-c17)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Situational stats at the snap (ACC-2026-0340 C17)

`game_2025.parquet` is game 401757313 (Liberty vs Kennesaw State, 2025), cut on 2026-12-15 from the
sportsdataverse-data `espn_cfb_pbp` release asset `play_by_play_2025.parquet` (updated
2026-12-14T10:44Z): its 192 plays and the 70 columns `cfb_situational_stats` reads, plus `homeTeamId`
and `awayTeamId`. One change: the release prints `pos_team` / `def_pos_team` as the school name, so
they are set from `pos_team_id` / `def_pos_team_id`, the ESPN ids the in-pipeline `plays_frame` carries
there.

It is the 2025 game whose scrimmage snaps most often change leading/tied/trailing state between the
after-play margin (`pos_score_diff`) and the snap margin (`pos_score_diff_start`): 13 snaps.
