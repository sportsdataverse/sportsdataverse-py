<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [NHL Records fixture payloads](#nhl-records-fixture-payloads)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# NHL Records fixture payloads

Captured from `https://records.nhl.com/site/api/`: on 2026-05-24 unless the
row says otherwise. Used by
`tests/test_nhl_aux_parsers.py` to exercise the `parse_nhl_records`
parser offline.

| File | Endpoint | Notes |
|---|---|---|
| `records_franchise.json`              | `/franchise`                          | 40 franchises |
| `records_franchise_team_totals.json`  | `/franchise-team-totals?limit=10`     | Franchise career-team totals |
| `records_coach.json`                  | `/coach?limit=10`                     | Coach bios (574 total) |
| `records_draft.json`                  | `/draft?limit=10`                     | Draft picks (13,152 total) |
| `records_player_records.json`         | `/player?limit=10`                    | Player records (23,313 total) |
| `records_attendance.json`             | `/attendance`                         | 80 years of attendance data |
| `records_skater_career_stats.json`    | `/skater-career-scoring-regular-season?limit=5&sort=[{"property":"points","direction":"DESC"}]` | Captured 2026-12-15: top 5 career scorers (27,339 total) |

Every endpoint ships the same `{data: [...], total: N}` shape so a
single parser handles all of them.

Captured 2026-12-29 from [NHL Records](https://records.nhl.com/site/api/coach-fewest-games-to-100-wins)
with limit=3. Files first, second and last use start=0, 3 and 3000 respectively.
The final request is beyond the 365 available rows.
