# Export nflfastR's naive win probability booster (fastrmodels::wp_model) as UBJSON for the try / kickoff WP
# parity test (tests/nfl/test_nfl_try_kickoff_wp.py).
#
# nflfastR's `wp` column is this booster (`get_preds_wp()`, `load_model("wp")`), so with it in place of sdv-py's
# own `wp_naive.ubj` (a different fit) `enrich_nfl_pbp` can be compared with live nflverse `wp` / `wpa` exactly,
# which tests the ported PAT and kickoff fixes rather than the difference between the two fits. Test-only: the
# package ships sdv-py's own boosters.
#
# Usage (from the sdv-py root): Rscript tests/fixtures/nfl_ep_wp/export_wp_fastrmodels.R
# Written with fastrmodels 2.1.0 and xgboost 3.2.1.1.

out <- file.path("tests", "fixtures", "nfl_ep_wp", "wp_fastrmodels.ubj")
booster <- xgboost::xgb.load.raw(fastrmodels::wp_model)
xgboost::xgb.save(booster, out)
cat(
  "wrote", out, "from fastrmodels", as.character(utils::packageVersion("fastrmodels")),
  "with xgboost", as.character(utils::packageVersion("xgboost")), "\n"
)
