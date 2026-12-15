# nflfastR's own overtime values of constructed states, for tests/nfl/test_nfl_ot_wp.py.
#
# overtime_states.csv holds 12 states (one row each: season, season_type, kind, yardline_100, down,
# ydstogo, secs, d, spread, phase, p_make, p_fg) that reach the branches no live overtime play in the
# fixture does: a touchdown that leaves the team down one (it goes for two), a tying kick on the second
# possession, must-score, the field goal and late kick options, the postseason clock, spread clamping
# and the kickoff. This script runs nflfastR's ot_wp_states() on them and writes
# overtime_states_oracle.csv: the states plus r_wp (use_spread = FALSE) and r_vegas_wp (TRUE).
#
# Usage (from the sdv-py root):
#   Rscript tests/fixtures/nfl_ep_wp/record_overtime_states_oracle.R <nflfastR checkout>
args <- commandArgs(trailingOnly = TRUE)
suppressMessages(pkgload::load_all(args[1], quiet = TRUE, export_all = TRUE))
dir <- "tests/fixtures/nfl_ep_wp"
st <- read.csv(file.path(dir, "overtime_states.csv"), stringsAsFactors = FALSE)
st$r_wp <- ot_wp_states(st, use_spread = FALSE)
st$r_vegas_wp <- ot_wp_states(st, use_spread = TRUE)
st$r_wp <- sprintf("%.17g", st$r_wp)
st$r_vegas_wp <- sprintf("%.17g", st$r_vegas_wp)
write.csv(st, file.path(dir, "overtime_states_oracle.csv"), row.names = FALSE, na = "NA")
cat(
  "nflfastR", as.character(utils::packageVersion("nflfastR", lib.loc = NULL)),
  system2("git", c("-C", args[1], "rev-parse", "--short=8", "HEAD"), stdout = TRUE), "\n"
)
