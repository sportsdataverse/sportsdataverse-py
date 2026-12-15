# Export nflfastR's overtime win probability model from R/sysdata.rda.
#
# Usage: Rscript export_nflfastr_ot_wp.R <nflfastR checkout> <output dir>
#
# Writes the raw drive outcome and drive duration boosters (ot_wp_out.ubj,
# ot_wp_dur.ubj), the dynamic program value tables (dp_<rule>_<len>_<kick>.bin,
# little-endian doubles of each [2 x 3 x 5 x 15 x 91] array in R's column-major
# order), the field goal make probability table (fg_prob_table.bin, [99 x 10]
# column-major) and meta.txt (scalars at full precision, column names, keys).
# build_ot_wp_tables.py turns these into the bundled
# sportsdataverse/nfl/models/ot_wp_tables.npz.

args <- commandArgs(trailingOnly = TRUE)
src <- args[1]
out <- args[2]
dir.create(out, showWarnings = FALSE, recursive = TRUE)
e <- new.env()
load(file.path(src, "R", "sysdata.rda"), envir = e)
m <- e$ot_wp_models

writeBin(m$out_raw, file.path(out, "ot_wp_out.ubj"))
writeBin(m$dur_raw, file.path(out, "ot_wp_dur.ubj"))

keys <- names(e$ot_wp_dp)
for (k in keys) {
  q <- e$ot_wp_dp[[k]]$Q
  stopifnot(identical(dim(q), c(2L, 3L, 5L, 15L, 91L)))
  writeBin(
    as.double(q),
    file.path(out, paste0("dp_", gsub("|", "_", k, fixed = TRUE), ".bin")),
    endian = "little"
  )
}

fg <- e$fg_prob_table
stopifnot(identical(dim(fg), c(99L, 10L)))
writeBin(as.double(fg), file.path(out, "fg_prob_table.bin"), endian = "little")

outcomes <- c("TD", "FG", "SAF", "OPPTD", "STOP")
num <- c(dur_unit = m$dur_unit, unlist(m$shape[outcomes]))
names(num)[-1] <- paste0("shape_", outcomes)
kick <- e$wp_vegas_model$kick_start
lines <- c(
  sprintf("%s=%.17g", names(num), num),
  paste0("kick_start=", paste(sprintf("%.17g", unname(kick)), collapse = ",")),
  paste0("dp_keys=", paste(keys, collapse = ",")),
  paste0("fg_cols=", paste(colnames(fg), collapse = ",")),
  paste0("xgboost_version=", m$xgboost_version),
  paste0("nflfastR_version=", read.dcf(file.path(src, "DESCRIPTION"))[, "Version"])
)
writeLines(lines, file.path(out, "meta.txt"))
