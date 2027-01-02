# Joint college rating fixtures

Real rows captured 2027-01-02 by `tools/models/cbb_joint_impact/capture_fixtures.py`, read by
`tests/tools/test_cbb_joint_impact.py` together with `tests/fixtures/cbb_rating_remodel/` and
`tests/fixtures/cbb_blended_rating/` (the same ten Big East teams, 2018 to 2020).

| File | Rows from | What it holds |
|---|---|---|
| `games_{season}.parquet` | `ncaa_mbb_possessions` | every game of the ten teams: contest id, both teams, ESPN game id |
| `schedule_{season}.parquet` | `espn_mens_college_basketball_schedules` | the conference ids ESPN gives the two teams in those games |
