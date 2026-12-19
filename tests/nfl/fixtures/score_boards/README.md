<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [NFL score and special teams captures](#nfl-score-and-special-teams-captures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# NFL score and special teams captures

These are projections of actual plays. No event, clock, team, score, classification or model output was inserted or edited.

On Dec 18, 2026, the local nfl-raw ESPN store was replayed with nfl-data a72066a959 and sportsdataverse-py 2a237fe4671, using the producer event list and process._process_one. Save the arguments at entry to calculate_wpa and calculate_epa, before applying the respective overlays.

- wp.parquet retains all 2,401 rows of 14 games and 24 input columns. Use the game_id column for the manifest. Tests also project out optional fields to exercise the public calculation interface on reduced schemas. The multi-game test omits the last rush of two real games to exercise the group boundary with non-null lead types.
- holder.parquet is the EPA input for 400554196713. The holder note follows the actual extra point.
- delay.parquet is the four rows with "Delay of Kickoff" from the captured WPA inputs, with the processor classification fields for the NFL view. The four ESPN IDs are 4009517063429, 4011278951020, 4014340301117 and 4014356411677.
- delay_nflverse.parquet is an independent projection from load_nfl_pbp for the 2017, 2019 and 2022 seasons. The original game IDs and play IDs select the four rows, preserving play_type, special and special_teams_play.
