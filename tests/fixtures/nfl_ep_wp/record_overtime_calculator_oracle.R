# nflfastR's calculate_win_probability() on the overtime fixture, for tests/nfl/test_nfl_ot_wp.py.
#
# Runs nflfastR's calculator on every row of overtime_wp_rows.parquet (the published wp / vegas_wp
# dropped first), once as captured and once without fixed_drive, and writes
# overtime_calculator_oracle.csv: game_id, play_id and r_wp / r_vegas_wp for each. The calculator's
# possession number reads fixed_drive when the frame has it, else drive.
#
# Usage (from the sdv-py root):
#   Rscript tests/fixtures/nfl_ep_wp/record_overtime_calculator_oracle.R <nflfastR checkout>
args <- commandArgs(trailingOnly = TRUE)
suppressMessages(pkgload::load_all(args[1], quiet = TRUE, export_all = TRUE))
dir <- "tests/fixtures/nfl_ep_wp"
d <- as.data.frame(arrow::read_parquet(file.path(dir, "overtime_wp_rows.parquet")))
d$wp <- NULL
d$vegas_wp <- NULL
a <- calculate_win_probability(d)
no_fd <- d
no_fd$fixed_drive <- NULL
b <- calculate_win_probability(no_fd)
num <- function(x) ifelse(is.na(x), "NA", sprintf("%.17g", x))
out <- data.frame(
  game_id = d$game_id,
  play_id = d$play_id,
  r_wp = num(a$wp),
  r_vegas_wp = num(a$vegas_wp),
  r_wp_drive = num(b$wp),
  r_vegas_wp_drive = num(b$vegas_wp)
)
write.csv(out, file.path(dir, "overtime_calculator_oracle.csv"), row.names = FALSE, quote = FALSE)
cat(
  "nflfastR", as.character(utils::packageVersion("nflfastR", lib.loc = NULL)),
  system2("git", c("-C", args[1], "rev-parse", "--short=8", "HEAD"), stdout = TRUE), "\n"
)
