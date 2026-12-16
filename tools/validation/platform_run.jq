# One platform run payload (sdv-web frontend/SETUP-platform.md) from a dataset's validation findings.
# Run as: jq -n --arg model_id .. --arg sport .. --arg run_name .. --arg run_url .. --arg repo ..
#           --arg branch .. --arg sha .. --slurpfile findings findings_<dataset>.json -f platform_run.jq
# Tested by tests/contracts/test_platform_run_jq.py.
#
# Gates:
#   * <check>: ERROR findings of each check, threshold 0, lte (the six core checks always).
#   * <check>:warn: WARN findings of each check that reports regressions as WARNs (GATED_WARN in
#     the cron's drift step), so a skipped or "no floors" box-parity run fails visibly.
#   * <reference>:<stat>[:joined]: box-parity rates, from the checks' INFO gate findings: observed
#     is the season nearest failing, threshold its floor minus its tolerance, gte. An unmeasured
#     rate (actual null) is observed 0 and fails. A gate record without its floor or tolerance is
#     an error (jq exits non-zero and the cron skips the payload with a warning), never a 0.
#     Rates and thresholds are compared at 0.01 points, as the checks compare them.
# status is "failed" when any gate fails. findings_total leaves out the INFO gate findings (they
# are rates, not findings).
["boxscore_parity_nfl", "boxscore_parity", "boxscore_parity_player", "boxscore_parity_team_box", "boxscore_parity_bball", "run_skipped"] as $gated
| ($findings[0] // []) as $f
| [$f[] | select(.severity == "info" and (.locator.gate? // null) != null)] as $rates
| [$f[] | select((.severity == "info" and (.locator.gate? // null) != null) | not)] as $real
| (["schema_contract", "extraction", "numeric_parity", "sweep",
    "boundary_leakage", "constant_column"] + [$f[].check] | unique) as $checks
| ([ $checks[] as $c
     | ([$f[] | select(.check == $c and .severity == "error")] | length) as $n
     | { name: $c, threshold: 0, observed: $n, comparison: "lte", passed: ($n == 0) } ]
   + [ $checks[] as $c | select($gated | index($c))
     | ([$f[] | select(.check == $c and .severity == "warn")] | length) as $n
     | { name: ($c + ":warn"), threshold: 0, observed: $n, comparison: "lte", passed: ($n == 0) } ]
   + [ $rates[]
     | (.locator.tolerance_pp // error("gate \(.locator.gate) carries no tolerance_pp")) as $tol
     | (.expected // error("gate \(.locator.gate) carries no floor")) as $floor
     | (($floor - $tol) * 100 | round / 100) as $t
     | { name: .locator.gate, threshold: $t, observed: (.actual // 0),
         comparison: "gte", passed: (.actual != null and .actual >= $t) } ]) as $gates
| {
    model_id: $model_id,
    sport: $sport,
    run_name: $run_name,
    status: (if any($gates[]; .passed | not) then "failed" else "completed" end),
    metrics: {
      findings_total: ($real | length),
      findings_error: ([$real[] | select(.severity == "error")] | length),
      findings_warn: ([$real[] | select(.severity == "warn")] | length)
    },
    gates: $gates,
    artifacts: [ { name: "GitHub Actions run", url: $run_url } ],
    git: { repo: $repo, branch: $branch, sha: $sha },
    tags: ["validation-cron"]
  }
