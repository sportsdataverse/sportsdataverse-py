# Refit every REML model cfb_player_war makes on a fixture with lme4, for test_reml_fits_match_lme4.
#
# Usage: Rscript record_golden.R <frames dir> <fixture dir> <tag>
#
# <frames dir> holds <tag>_fit<i>.csv from dump_frames.py: y, the fixed-effect columns x0.. (x0 the
# intercept) and the integer grouping codes g0... Each is fit as y ~ 0 + x0 + ... + (1 | g0) + ... by REML,
# the formula cfb_player_war's fitter solves, and one row per random-effect SD, plus the residual SD, goes
# to <fixture dir>/golden_lme4_<tag>_models.csv with nobs and the REML criterion.

args <- commandArgs(trailingOnly = TRUE)
stopifnot(length(args) == 3)
frames_dir <- args[[1]]
fixture_dir <- args[[2]]
tag <- args[[3]]

files <- list.files(frames_dir, pattern = sprintf("^%s_fit[0-9]+\\.csv$", tag), full.names = TRUE)
files <- files[order(as.integer(sub(".*_fit([0-9]+)\\.csv$", "\\1", files)))]
stopifnot(length(files) > 0)

rows <- lapply(seq_along(files), function(i) {
  d <- utils::read.csv(files[[i]])
  xs <- grep("^x[0-9]+$", names(d), value = TRUE)
  gs <- grep("^g[0-9]+$", names(d), value = TRUE)
  for (g in gs) d[[g]] <- factor(d[[g]])
  f <- stats::as.formula(paste("y ~ 0 +", paste(xs, collapse = " + "), "+",
                               paste(sprintf("(1 | %s)", gs), collapse = " + ")))
  fit <- lme4::lmer(f, data = d, REML = TRUE)
  vc <- as.data.frame(lme4::VarCorr(fit))
  data.frame(fit = i - 1L, term = vc$grp, sd = vc$sdcor, nobs = nrow(fit@frame),
             reml = lme4::REMLcrit(fit))
})
utils::write.csv(do.call(rbind, rows), file.path(fixture_dir, sprintf("golden_lme4_%s_models.csv", tag)),
                 row.names = FALSE)
