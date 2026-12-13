# Add nflfastR master's air / YAC WPA to air_wp_rows.parquet (tests/nfl/test_ep_wp_air_yac.py oracle).
#
# Runs nflfastR's own add_air_yac_wp_variables() from a local checkout of nflverse/nflfastR master
# (loaded with pkgload) on the captured rows. Its WP scorer, get_preds_wp(), is pointed at sdv-py's
# bundled sportsdataverse/nfl/models/wp_naive.ubj: nflfastR master scores with fastrmodels::wp_model,
# a different booster, so this holds the model fixed and tests the method. The rows are regulation only,
# so nflfastR's overtime model (add_ot_air_wp) is not reached; sdv-py does not port it (see ep_wp._air_wp).
#
# Usage (from the sdv-py root):
#   Rscript tests/fixtures/nfl_ep_wp/record_air_wp_oracle.R <nflfastR checkout> [<fixture>]
# Writes nflfastr_air_wpa / nflfastr_yac_wpa into <fixture> (default
# tests/fixtures/nfl_ep_wp/air_wp_rows.parquet; also run on air_wp_null_probes.parquet).

suppressPackageStartupMessages({
  library(data.table)
  library(arrow)
})

args <- commandArgs(trailingOnly = TRUE)
stopifnot(length(args) %in% 1:2)
pkgload::load_all(args[[1]], quiet = TRUE, export_all = TRUE)
ns <- asNamespace("nflfastR")

booster <- xgboost::xgb.load("sportsdataverse/nfl/models/wp_naive.ubj")
sdv_wp <- function(pbp) stats::predict(booster, ns$model_matrix(pbp, ns$wp_model_features))
unlockBinding("get_preds_wp", ns)
assign("get_preds_wp", sdv_wp, envir = ns)

path <- if (length(args) == 2) args[[2]] else "tests/fixtures/nfl_ep_wp/air_wp_rows.parquet"
rows <- as.data.table(read_parquet(path))
stopifnot(all(rows$qtr <= 4, na.rm = TRUE))
rows[, home := as.numeric(posteam == home_team)]
out <- ns$add_air_yac_wp_variables(copy(rows))
rows[, nflfastr_air_wpa := out$air_wpa]
rows[, nflfastr_yac_wpa := out$yac_wpa]
rows[, home := NULL]
write_parquet(rows, path)
cat(path, nrow(rows), "rows;", sum(!is.na(rows$nflfastr_air_wpa)), "with air WPA\n")
cat("nflfastR", system2("git", c("-C", args[[1]], "rev-parse", "--short", "HEAD"), stdout = TRUE), "\n")
