<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [October quality review follow-ups](#october-quality-review-follow-ups)
  - [Subsequent reports](#subsequent-reports)
  - [Native schema checks](#native-schema-checks)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# October quality review follow-ups

[The ledger](review_948.csv) follows the 70 entries in
[issue 948](https://github.com/sportsdataverse/sportsdataverse-py/issues/948)
in source order. Each row gives a decision, a file to inspect and the reason.
A fixed row identifies the change that can be verified. A superseded row records
a later repair or a measurement that invalidated the original report.
A declined row records why a broader change would be unsafe or unnecessary.
A production release requires a separate check against published assets.

## Subsequent reports

| Report | Decision and verification |
| --- | --- |
| R945 | Replay on pandas 2.3.3 and 3.0.6 found 134 and 22 literal nan cells across 38 On3 captures. Only those cells became null. Preserve explicit scalar feeds. Validate record lists in MLS, NWSL and PFF, and ignore unusable odds children while keeping valid siblings. See [provider tests](../../../tests/test_provider_scalar_parsers.py). |
| R412 | [MBB raw 21](https://github.com/sportsdataverse/ncaa-mbb-hoops-raw/pull/21) and [WBB raw 17](https://github.com/sportsdataverse/ncaa-wbb-hoops-raw/pull/17) restrict parsing by season, clear resolved failures and propagate exhausted retries and killed workers. Both produced only the requested 2025 game in an offline two-season replay. The empty 2023 case returned 2. Both repositories passed the orphan check. |
| R960 | Keep the documented stint boundary until an actual first-second event establishes the right on-ice lineup. Neither cited capture had one. A general boundary shift would change existing end-second credits. |
| R967 | MLB scalar lists now report drift when there is no later usable key. Sports247 drops null rows before shape checks. The shared validator already short-circuits dictionaries. Enum signatures are normalized and no obsolete helper calls remain. |
| R969 | Historical reconstruction already avoids fabricating pre-2010 odds. Removing the overtime kickoff adjustment raised mean absolute error from 0.11324 to 0.11674 over ten matched kicks. Keep the adjustment. All 12 observed missing-kickoff handoffs matched the first third-quarter board within 0.000000015. |
| 971 | Both adjacent snaps must have second-quarter drive anchors, compatible neighbors and descending clocks. All 22 corrected snaps matched the Shield and nflverse clocks and quarters in a scan of 3,216 summaries. Do not sort every legacy game by event ID. |
| R974 | The rejected 2018 layout is already identified. The [basketball tests](../../../tests/mbb/test_mbb_ncaa_game_pbp.py) now pin retry count and final status. Both new mutations were killed. The broken-parser fixture only applies to the two tests that request it. |
| R973 and R975 | Trailing stoppages no longer prevent settlement on the last real snap in games 400791625 and 401326436. The safety in 401671697 has a capture-backed regression. The repair does not reinterpret all field goals. |

## Native schema checks

The two generated runtime modules now use the captured Liiga and EuroLeague
schemas. All 69 fields in three legacy PFF player reports match the corresponding
API names and primitive types. Five strict expected failures still document
where a single response would give an incomplete schema.
[The capture inventory](../../../tests/codegen/native_gaps.json) records the
exact missing and extra fields. The native sweep checks row counts, column order,
types, nulls and both return backends independently of those expected failures.
Use the pitch and exit velocity arrays separately for Statcast. These are two
views of one game, so neither establishes the full schema of a neighboring game.

| Capture | Decision |
|---|---|
| Kalshi series | Keep `product_metadata_scope`. The original list omits scope. The metadata-enabled list and individual endpoints agree on the two matching basketball and soccer records across both backends. |
| NFL game by slug | Keep `replays`. The one game in this response omits it. |
| MLB Statcast gamefeed | Keep the two projections distinct. The four pitch rows add 39 keys and lack nine batted-ball keys found in the same response's `exit_velocity` records. Validate both projections before revising the public schema. |
| PFF offense pass blocking | PFF’s weekly example for game 23108 supplies all 20 fields missing from the career example. Check both backends against the weekly response and retain the separate strict career expectation. |
| PFF receiving leaders | Keep the eight WAR and WAA fields added in #1256. This three-row capture predates them. |
