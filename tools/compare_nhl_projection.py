# tools/compare_nhl_projection.py
"""Score ``nhl_player_projection`` beside a public NHL projection. A comparison: nothing is fitted or chosen here.

The public one is Scott Cullen's (https://scottcullenhockey.substack.com), an analyst's yearly spreadsheet published
in September. His posts for the three seasons read here say to make a copy and do what you like with the numbers. The
spreadsheets are read when this runs, and only the scores below leave it: his numbers are not kept in this repository.

What is compared, fixed before the first run:

- Skaters he projects who also have a projection from us, so rookies are left out. He lists the 400 or so he
  expects to score most, with hits, blocked shots and shots on goal for the first 320.
- Season totals, everyone counted, a skater who did not play as 0; and points a game, weighted by games played, which
  takes the guess about injuries out.
- Squared error, the gap clustered by player. A gap within two standard errors is a tie.
- The same on the last season's 250 top scorers, a group neither projection picked.

Usage::

    uv run python tools/compare_nhl_projection.py
    uv run python tools/compare_nhl_projection.py --boxscores boxscores.parquet --seasons 2026
"""

from __future__ import annotations

import argparse
import io
import sys
import time

import numpy as np
import polars as pl

from sportsdataverse._common_crosswalk_basketball import normalize_name
from sportsdataverse.dl_utils import download
from sportsdataverse.nhl.nhl_loaders import load_nhl_skater_boxscores
from sportsdataverse.nhl.nhl_player_projection import (
    HISTORY_SEASONS,
    ages,
    project_skaters,
    skater_bios,
    skater_seasons,
)
from tools.fit_nhl_player_projection import clustered

#: Season, spreadsheet, and the name of its tab of top scorers. The post that links each one gives leave to copy it.
SHEETS = {
    2024: ("1oA1tn4abOQUTADgfZHL6H-M-PQbD90pqHfCAC3fkCvg", "Top 350+ Scorers"),
    2025: ("1bWwa9h24kb-NjdpHGkPoccmLDIBuIxsNs9Uz7IPHMRM", "Top 400+ Scorers"),
    2026: ("19mQe8r3Hp9b8IGXvQ1-_A_snx8KX62_K2vuPBu0_aWg", "Top 400+ Scorers"),
}
FANTASY_TAB = "Position-By-Position Fantasy Rankings"
COLUMNS = {"GP": "games", "G": "goals", "A": "assists", "PTS": "points"}
FANTASY_COLUMNS = {"SOG": "shots_on_goal", "HITS": "hits", "BLOCKS": "blocked_shots"}
TOP_SCORERS = 250


def read_tab(text: str, columns: dict[str, str]) -> pl.DataFrame:
    """``name``, ``position_group`` and ``columns`` of one tab's CSV; repeated headers and blank rows are dropped."""
    tab = pl.read_csv(io.StringIO(text), infer_schema=False)
    missing = {"PLAYER", "POS", *columns} - set(tab.columns)
    if missing:  # Google answers an unknown tab name with the first tab
        raise ValueError(f"the spreadsheet tab has no {sorted(missing)}")
    return (
        tab.filter(pl.col("PLAYER").is_not_null() & pl.col("POS").is_in(["C", "LW", "RW", "D"]))
        .select(
            name="PLAYER",
            position_group=pl.when(pl.col("POS") == "D").then(pl.lit("D")).otherwise(pl.lit("F")),
            **{new: pl.col(old).cast(pl.Float64) for old, new in columns.items()},
        )
        .unique(["name", "position_group"], keep="first", maintain_order=True)
    )


def public_projection(season: int) -> pl.DataFrame:
    """His projection of one season, both tabs, columns suffixed ``_his``."""
    sheet, scorers = SHEETS[season]
    url = f"https://docs.google.com/spreadsheets/d/{sheet}/gviz/tq"
    tabs = []
    for tab, columns in ((scorers, COLUMNS), (FANTASY_TAB, FANTASY_COLUMNS)):
        answer = download(url, params={"tqx": "out:csv", "sheet": tab})
        answer.raise_for_status()
        tabs.append(read_tab(answer.text, columns))
        time.sleep(1)
    his = tabs[0].join(tabs[1], on=["name", "position_group"], how="left")
    return his.rename({c: f"{c}_his" for c in his.columns if c not in ("name", "position_group")})


def full_names(bios: pl.DataFrame) -> pl.DataFrame:
    """``player_id``, ``name`` and ``position_group`` from the bios report: the boxscores hold initials."""
    return bios.select(
        "player_id",
        name="skater_full_name",
        position_group=pl.when(pl.col("position_code") == "D").then(pl.lit("D")).otherwise(pl.lit("F")),
    )


def match(his: pl.DataFrame, names: pl.DataFrame) -> pl.DataFrame:
    """``his`` with ``player_id``: the same name at the same position, else the one skater of that surname and initial."""

    def keyed(frame: pl.DataFrame) -> pl.DataFrame:
        key = pl.Series("key", [normalize_name(n.replace(".", "")) for n in frame["name"]])  # "J.J." is "JJ"
        # "Mitch" and "Mitchell" share an initial and a surname
        short = pl.Series("short", [f"{k[:1]} {k.partition(' ')[2]}" for k in key])
        return frame.with_columns(key, short)

    left, right = keyed(his), keyed(names).select("player_id", "position_group", "key", "short")
    parts = []
    for on in ("key", "short"):
        single = right.filter(pl.len().over(on, "position_group") == 1).select("player_id", "position_group", on)
        found = left.join(single, on=[on, "position_group"], how="inner")
        parts.append(found.select(*his.columns, "player_id"))
        left = left.join(found.select("key", "position_group"), on=["key", "position_group"], how="anti")
        right = right.join(found.select("player_id"), on="player_id", how="anti")
    return pl.concat(parts)


def paired(
    seasons: pl.DataFrame, names: pl.DataFrame, his: pl.DataFrame, births: pl.DataFrame, season: int
) -> pl.DataFrame:
    """One row per skater both projected: ours, his (``_his``), last season (``_last``) and what happened (``_real``)."""
    stats = [*COLUMNS.values(), *FANTASY_COLUMNS.values()]
    totals = seasons.with_columns(points=pl.col("goals") + pl.col("assists"), games=pl.col("gp"))
    before, after = (
        totals.filter(pl.col("season") == year).select("player_id", *(pl.col(c).alias(f"{c}_{tag}") for c in stats))
        for year, tag in ((season - 1, "last"), (season, "real"))
    )
    known = names.join(seasons.filter(pl.col("season") >= season - HISTORY_SEASONS), on="player_id", how="semi")
    found = match(his, known)
    ours = project_skaters(seasons, season, ages(births, season), season_games=82)
    rank = pl.struct(-pl.col("points_last").fill_null(0), "player_id").rank("ordinal")
    everyone = ours.join(before, on="player_id", how="left").with_columns(top=rank <= TOP_SCORERS)
    rows = everyone.join(found.drop("name", "position_group"), on="player_id").join(after, on="player_id", how="left")
    print(
        f"{season}: he lists {his.height}, {rows.height} also have a projection from us; "
        f"{rows['top'].sum()} of last season's {TOP_SCORERS} top scorers are among them"
    )
    filled = [f"{c}_{tag}" for c in stats for tag in ("last", "real")]
    return rows.with_columns(pl.col(filled).fill_null(0), season=pl.lit(season))


def scores(rows: pl.DataFrame) -> pl.DataFrame:
    """Per stat: skater seasons, root mean squared error of each, mean miss of each, and the gap in squared error."""
    out = []
    for stat in (*COLUMNS.values(), *FANTASY_COLUMNS.values(), "points a game"):
        if stat == "points a game":
            part = rows.filter(pl.col("games_real") > 0)
            size = part["games_real"].to_numpy()
            real, ours, his, last = (
                (part[f"points{tag}"] / part[f"games{tag}"]).fill_nan(0).to_numpy()
                for tag in ("_real", "", "_his", "_last")
            )
        else:
            part = rows.filter(pl.col(f"{stat}_his").is_not_null())
            size = np.ones(part.height)
            real, ours, his, last = (part[f"{stat}{tag}"].to_numpy() for tag in ("_real", "", "_his", "_last"))
        gap, se = clustered((ours - real) ** 2 - (his - real) ** 2, size, part["player_id"].to_numpy())
        line = {"stat": stat, "n": part.height}
        for name, values in (("ours", ours), ("his", his), ("last_season", last)):
            line[f"rmse_{name}"] = float(np.sqrt(np.average((values - real) ** 2, weights=size)))
        line |= {f"bias_{n}": float(np.average(v - real, weights=size)) for n, v in (("ours", ours), ("his", his))}
        better = "ours" if gap + 2 * se < 0 else "his" if gap - 2 * se > 0 else "tie"
        out.append(line | {"gap": gap, "se": se, "better": better})
    return pl.DataFrame(out)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--boxscores", default=None, help="parquet of the skater boxscores (default: the release)")
    parser.add_argument("--seasons", nargs="+", type=int, default=sorted(SHEETS), choices=sorted(SHEETS))
    args = parser.parse_args(argv)
    first, last = min(args.seasons) - HISTORY_SEASONS, max(args.seasons)
    boxscores = pl.read_parquet(args.boxscores) if args.boxscores else load_nhl_skater_boxscores(range(first, last + 1))
    seasons, bios = skater_seasons(boxscores), skater_bios(first, last)
    names = full_names(bios)
    rows = pl.concat([paired(seasons, names, public_projection(s), bios, s) for s in args.seasons])
    with pl.Config(tbl_cols=-1, tbl_rows=-1, tbl_width_chars=160, float_precision=3, tbl_hide_dataframe_shape=True):
        for label, part in (
            ("everyone both project", rows),
            (f"last season's {TOP_SCORERS} top scorers", rows.filter("top")),
            ("forwards", rows.filter(pl.col("position_group") == "F")),
            ("defensemen", rows.filter(pl.col("position_group") == "D")),
        ):
            print(f"== {label}: {part.height} skater seasons, {part['player_id'].n_unique()} skaters")
            print(scores(part))
    return 0


if __name__ == "__main__":
    sys.exit(main())
