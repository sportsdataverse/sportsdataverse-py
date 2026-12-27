<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Function complexity review](#function-complexity-review)
  - [Review at 3984a1be3f6f](#review-at-3984a1be3f6f)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Function complexity review

From a checkout with both commits and the pinned Ruff version, run
`uv run --frozen python tools/changed_quality.py 04f8188095f7 --scoreboard 3984a1be3f6f`.
Replace the commits for another review. The command reads committed Python
sources and Ruff settings into temporary directories. The working tree can
contain uncommitted edits. No measured code runs.

Each row identifies a path, qualified function and threshold. A move or
rename yields a removal and an addition. Repeated definitions with the same
name count separately. The first number counts module edits in the last 50
first-parent commits through the second revision, including merges against
their first parent. Shallow clones give shorter histories. Fetch enough
history before comparing priorities.

The scoreboard's generated-file exclusions apply to both revisions.
The existing one-argument CI report still covers edited files, broad catches
and type suppressions. This full comparison also catches deletions. Neither
report grants credit against the aggregate gate.

## Review at 3984a1be3f6f

| Threshold | Before | Entered | Left | After |
| --- | ---: | ---: | ---: | ---: |
| Over 100 lines | 310 | 7 | 3 | 314 |
| Over 200 lines | 49 | 2 | 4 | 47 |
| Ruff C901 | 222 | 3 | 2 | 223 |

Review in descending order of module edits, grouping related findings.
Each action below requires parity on real captures before extraction.

| Edits | New finding | Next action |
| ---: | --- | --- |
| 5 | `NFLPlayProcess.__credit_to_spot_of_foul` over 200 and `.__scoring_results` over 100 | Hold for NFL rebuild clearance. Replay enforcement spots and nullified scores separately before touching either rule. |
| 4 | `chain_maps.nhl_chain_steps` C901 | Isolate block attribution and replay both legacy and current team conventions. |
| 3 | `cfb_pbp._credit_pass_and_rush` and `fox_common._classify` over 100 | Separate credit assignment from classification. Verify team and player totals as well as play labels. |
| 2 | `nba_shot_value.score_shot_xpoints` over 100 | Test the input boundary and the scoring step independently. |
| 1 | `nhl_rapm.build_stints` over 200 | Pin shift-boundary outputs before separating lineup transitions. |
| 1 | `to_espn_summary._validate_projection_inputs` and `vendor_wording._nfl_wording` C901 | Group checks by payload section and rewrites by play type. Hold NFL changes for clearance. |

**Intentional exceptions at this revision.** Keep three recently extracted
helpers counted over 100 lines. In `series._earned_yards` and
`series._series_boundaries`, keeping each Polars expression group together
makes the difference between the earning snap and the next series visible.
In `fixed_drives._possession_boundaries`, timeout lookbacks depend on the
same team-change ordering. Each module changed once. Revisit each exception
when its attribution or possession rules next change. No rule is suppressed.

The following functions left their previous groups.

- `CFBPlayProcess.__add_new_play_types`, `create_situational_stats` and
  `add_fixed_drives_series` left both length groups.
- `add_series_data` left the over-200 group only.
- `create_situational_stats` and `cba_runtime._get` left C901.
