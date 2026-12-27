<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [`cfb_committee_2024_2025`: two real seasons and the committee's final order](#cfb_committee_2024_2025-two-real-seasons-and-the-committees-final-order)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# `cfb_committee_2024_2025`: two real seasons and the committee's final order

Read by `tests/cfb/test_cfb_committee_sims.py`. The two seasons the constants were not fitted on.

- **`games.csv`**: every 2024 and 2025 regular-season game with an FBS team, conference title games included
  (`CONF_CHAMP`), engine schema, real results. From the `cfb_schedule` release, read 2026-12-24. Army-Navy is
  left out: it is played after the selection.
- **`teams.csv`**: one row per team in those games with `conference` and `division`, the last regular-season
  `rating` (`adj_net`) and `games` of the `cfb_ratings_weekly` release (FBS only), and `committee_rank`, the
  committee's final top 25 from ESPN's `rankings/21` (the same rows as
  `tools/models/cfb_season_sims/committee_rankings.csv`).
