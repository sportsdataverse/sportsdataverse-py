# Refit every REML model cfb_player_war makes on a fixture with lme4, for test_reml_fits_match_lme4.
#
# Usage: Rscript record_golden.R <frames dir> <fixture dir> <tag>
#
# <frames dir> holds <tag>_fit<i>.csv from dump_frames.py: y, the fixed-effect columns x0.. (x0 the
# intercept) and the integer grouping codes g0... Each is fit as y ~ 0 + x0 + ... + (1 | g0) + ... by REML,
# the formula cfb_player_war's fitter solves. Writes to <fixture dir>:
# * golden_lme4_<tag>_models.csv: one row per random-effect SD, plus the residual SD, with nobs and the
#   REML criterion;
# * golden_lme4_<tag>_ranef.csv: every level's conditional mode (ranef), keyed by fit, group and code.

args <- commandArgs(trailingOnly = TRUE)
stopifnot(length(args) == 3)
frames_dir <- args[[1]]
fixture_dir <- args[[2]]
tag <- args[[3]]

files <- list.files(frames_dir, pattern = sprintf("^%s_fit[0-9]+\\.csv$", tag), full.names = TRUE)
files <- files[order(as.integer(sub(".*_fit([0-9]+)\\.csv$", "\\1", files)))]
stopifnot(length(files) > 0)

fits <- lapply(seq_along(files), function(i) {
  d <- utils::read.csv(files[[i]])
  xs <- grep("^x[0-9]+$", names(d), value = TRUE)
  gs <- grep("^g[0-9]+$", names(d), value = TRUE)
  for (g in gs) d[[g]] <- factor(d[[g]])
  f <- stats::as.formula(paste("y ~ 0 +", paste(xs, collapse = " + "), "+",
                               paste(sprintf("(1 | %s)", gs), collapse = " + ")))
  secs <- system.time(fit <- lme4::lmer(f, data = d, REML = TRUE))[["elapsed"]]
  vc <- as.data.frame(lme4::VarCorr(fit))
  re <- as.data.frame(lme4::ranef(fit))
  message(sprintf("%s fit %d: %d rows, q %d, %.1f s", tag, i - 1L, nrow(fit@frame), nrow(re), secs))
  list(
    models = data.frame(fit = i - 1L, term = vc$grp, sd = vc$sdcor, nobs = nrow(fit@frame),
                        reml = lme4::REMLcrit(fit)),
    ranef = data.frame(fit = i - 1L, group = as.character(re$grpvar),
                       level = as.integer(as.character(re$grp)), value = re$condval)
  )
})
out <- function(part) do.call(rbind, lapply(fits, `[[`, part))
utils::write.csv(out("models"), file.path(fixture_dir, sprintf("golden_lme4_%s_models.csv", tag)),
                 row.names = FALSE)
utils::write.csv(out("ranef"), file.path(fixture_dir, sprintf("golden_lme4_%s_ranef.csv", tag)),
                 row.names = FALSE)
