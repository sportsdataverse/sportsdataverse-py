"""Fail when a completed FBS game has no plays in the released file and nobody wrote down why.

python -m tools.validation.cfb_play_coverage RELEASES 2023 2024 ...
RELEASES holds one folder per sportsdataverse-data tag: cfb_schedules and espn_cfb_pbp. Exit 1 lists each
unexplained game and each listed gap that has since been filled, so cfb_known_gaps.csv cannot go stale.

A listing records missing data. It never approves another source, and its row is removed only once ESPN-keyed
plays are published. ``status`` says what the other sources hold:

no_plays: ESPN's summary has no drives for the game.
  ncaa_agrees        the NCAA play list matches ESPN's box totals and score
  ncaa_needs_ot      the NCAA list stops at regulation; ESPN's core plays and CFBD both hold the overtime snaps
  ncaa_grounding     the NCAA list matches once one intentional grounding is counted as the box counts it
  ncaa_sides_swapped the NCAA list names the wrong team on offense throughout
  sources_conflict   the official box and the play lists disagree and no source settles it
  unreviewed         no alternative has been checked against the box
no_second_ot_snap: one team's second-overtime series has no play. An NCAA drive result alone never fills it.
  outside_drives     ESPN lists the scoring play in scoringPlays, which the parser reads only to order plays
  cfbd_only          only the CFBD-derived release has the snaps
  core_only          only ESPN's core plays has a snap, filed under the other period and team
  no_source          no source checked has a snap
"""

from __future__ import annotations

import argparse
from pathlib import Path

import polars as pl

KNOWN_GAPS = Path(__file__).with_name("cfb_known_gaps.csv")
STATUSES = {
    "no_plays": {
        "ncaa_agrees",
        "ncaa_needs_ot",
        "ncaa_grounding",
        "ncaa_sides_swapped",
        "sources_conflict",
        "unreviewed",
    },
    "no_second_ot_snap": {"outside_drives", "cfbd_only", "core_only", "no_source"},
}
PLAY_COLUMNS = ["game_id", "period", "start.pos_team.id", "start.down", "type.text"]
#: Rows that can carry a down and are no snap: a series holding only these is still a gap.
NOT_A_SNAP = r"(?i)^(?:timeout|end |coin toss|penalty|official)"


def known_gaps(path: Path = KNOWN_GAPS) -> pl.DataFrame:
    """The recorded gaps, refused when a row is repeated or its status is not one described above."""
    gaps = pl.read_csv(path, schema_overrides={"team_id": pl.Int64})
    if gaps.select("gap", "game_id", "team_id").is_duplicated().any():
        raise ValueError(f"{path.name} lists a gap twice")
    for gap, status, team, evidence in gaps.select("gap", "status", "team_id", "evidence").iter_rows():
        if status not in STATUSES.get(gap, ()) or (team is None) == (gap == "no_second_ot_snap"):
            raise ValueError(f"{path.name} has an unknown gap: {gap}, {status}, {team}")
        if (evidence is None) != (status == "unreviewed"):
            raise ValueError(f"{path.name}: a reviewed gap needs evidence, an unreviewed one has none")
    return gaps


def coverage_errors(season: int, schedule: pl.DataFrame, plays: pl.DataFrame, gaps: pl.DataFrame) -> list[str]:
    """Unlisted empty games, and listings the released plays or schedule no longer support."""
    gaps = gaps.filter(pl.col("season") == season)
    finished = schedule.filter(pl.col("completed") & pl.col("fbs_participant"))
    expected = set(finished["game_id"].to_list())
    empty = expected - set(plays["game_id"].to_list())
    listed = set(gaps.filter(pl.col("gap") == "no_plays")["game_id"].to_list())
    errors = [f"{season} {game}: completed, no plays, not listed" for game in sorted(empty - listed)]
    errors += [f"{season} {game}: listed, but it has plays now" for game in sorted((listed & expected) - empty)]
    unknown = set(gaps["game_id"].to_list()) - expected
    errors += [f"{season} {game}: listed, but not a completed FBS game" for game in sorted(unknown)]
    snaps = plays.filter(
        (pl.col("period") == 6) & pl.col("start.down").is_between(1, 4) & ~pl.col("type.text").str.contains(NOT_A_SNAP)
    )
    series = set(snaps.select("game_id", "start.pos_team.id").iter_rows())
    sides = gaps.filter(pl.col("gap") == "no_second_ot_snap").select("game_id", "team_id").iter_rows()
    errors += [f"{season} {g}: team {t} has a second-overtime snap now" for g, t in sorted(set(sides) & series)]
    return errors


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("releases", type=Path)
    parser.add_argument("seasons", type=int, nargs="+")
    args = parser.parse_args()
    gaps, errors = known_gaps(), []
    for season in args.seasons:
        schedule = pl.read_parquet(args.releases / "cfb_schedules" / f"cfb_schedules_{season}.parquet")
        path = args.releases / "espn_cfb_pbp" / f"play_by_play_{season}.parquet"
        errors += coverage_errors(season, schedule, pl.read_parquet(path, columns=PLAY_COLUMNS), gaps)
    print("\n".join(errors) or "Every completed FBS game has plays or a recorded gap.")
    return int(bool(errors))


if __name__ == "__main__":
    raise SystemExit(main())
