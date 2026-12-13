# Download nflWAR's published 2009-2017 season estimates (WPA-based, qb_perc replacement) and write the
# player tables to one CSV, the comparison set for tools/validate_nfl_player_war.py.
#
# The estimates live in ryurko/nflWAR-paper-results, which carries no license: they are read at run time
# and never committed here.
#
# Usage: Rscript tools/extract_nflwar_published.R <out_dir>
# Needs lme4 installed (the .rds files hold fitted lmer objects).

args <- commandArgs(trailingOnly = TRUE)
out_dir <- if (length(args)) args[1] else tempdir()
dir.create(out_dir, showWarnings = FALSE, recursive = TRUE)
sha <- "faadb40562896644eb37ca3767f1fcd74d1856d0"
base <- sprintf(
  "https://raw.githubusercontent.com/ryurko/nflWAR-paper-results/%s/data/season_estimates/wpa_based/qb_perc",
  sha
)
cols <- c("Player_ID_Name", "Pass_Attempts", "Rush_Attempts", "Sacks", "Targets",
          "air_WAR", "yac_WAR", "rush_WAR", "total_WAR")
out <- list()
for (season in 2009:2017) {
  dest <- file.path(out_dir, sprintf("wpa_model_results_%d.rds", season))
  if (!file.exists(dest)) {
    url <- sprintf("%s/wpa_model_results_%d.rds", base, season)
    tmp <- paste0(dest, ".part")
    # download.file() can fail by error or by a nonzero status; either way no partial file is kept
    ok <- tryCatch(download.file(url, tmp, mode = "wb", quiet = TRUE) == 0, error = function(e) FALSE)
    if (!ok) {
      unlink(tmp)
      stop("download failed: ", url)
    }
    stopifnot(file.rename(tmp, dest))
  }
  res <- readRDS(dest)
  for (pos in c("QB", "RB", "WR", "TE")) {
    t <- as.data.frame(res[[paste0(pos, "_table")]])
    for (k in setdiff(cols, names(t))) t[[k]] <- NA
    t <- t[, cols]
    t$position <- pos
    t$season <- season
    out[[length(out) + 1]] <- t
  }
}
res <- do.call(rbind, out)
path <- file.path(out_dir, "nflwar_published_wpa_perc_2009_2017.csv")
write.csv(res, path, row.names = FALSE)
cat("wrote", nrow(res), "rows to", path, "\n")
