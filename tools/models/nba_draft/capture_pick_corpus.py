"""Capture the pick-curve corpus and the 2019 pre-draft replay slices (release assets + EuroLeague API).

Writes, under ``tests/fixtures/nba_draft/``:

- ``pick_corpus.parquet``: every drafted player, draft classes 2003-2019.
  Columns: ``player_id:Utf8``, ``draft_year``, ``overall_pick``,
  ``player_name``, ``career_value``, ``rookie_value``, ``soph_value``,
  ``rookie_min``, ``value_4y``.
  - Picks come from the ``nba_stats_draft`` release. That release stamps a
    draft with the END year of the season it opens, so the 2013 draft reads
    2014 and is shifted back here.
  - Labels are the shipped box-value formula (``LEAGUE_CONSTANTS["nba"]``,
    the same per-player possession estimate as ``fit_box_value.py``) on the
    ``nba_stats_player_season_stats`` release (regular season, totals, base),
    counting seasons after the draft only.
  - ``rookie_*`` is the first such season and ``soph_value`` the second.
  - ``value_4y`` is the fixed-horizon label of ``REGATE_PREREGISTRATION.md``: the seasons ending
    ``draft_year + 1`` through ``draft_year + 4``, a season not played counting 0.
  - Seasons through 2025-26 only; the season in progress is never read.
  - A pick who never played gets 0.
  - Classes after 2019 are left out on purpose: 2020-2023 were spent as the rebuild's
    test windows and 2024-2025 is the unscored rookie reserve.
- ``pre_draft_2019/*.parquet``: each pre-draft source cut to the rows the 2019
  picks can match, plus ``expected.parquet`` (the live
  ``pre_draft_features`` output), and ``draft_raw.parquet`` (the 2019 class as
  the ``nba_stats_draft`` release publishes it), for offline replay tests.

- ``post_<first>_<last>.parquet`` (``--post FIRST LAST``): the same labels plus ``first_season``
  for classes after the corpus, written only for a window ``REGATE_PREREGISTRATION.md`` lets the
  re-gate score.

Run: ``uv run python tools/models/nba_draft/capture_pick_corpus.py [--corpus-only | --post FIRST LAST]``
(network: GitHub releases + api-live.euroleague.net; never stats.nba.com).
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import polars as pl

from sportsdataverse.nba._nba_draft_features import _default_loaders, _flip, _nkey, pre_draft_features
from sportsdataverse.nba.nba_draft_constants import BOX_VALUE_FEATURES, get_constants
from sportsdataverse.nba.nba_loaders import load_nba_stats_draft, load_nba_stats_player_season_stats

FIXTURE_DIR = Path("tests/fixtures/nba_draft")
FIRST_CLASS, LAST_CLASS = 2003, 2019
REPLAY_CLASS = 2019
LAST_SEASON_START = 2025  # the 2025-26 season; the season in progress is never read
HORIZON = 4  # value_4y: seasons from the draft (REGATE_PREREGISTRATION.md)
RESERVE = (2024, 2025)  # the unscored rookie reserve
REGATE_RESULTS = Path("tools/models/nba_draft/regate_results.json")


def draft_picks(classes: list[int]) -> pl.DataFrame:
    raw = load_nba_stats_draft(seasons=classes)
    return raw.filter(pl.col("overall_pick").is_not_null() & (pl.col("overall_pick") > 0)).select(
        pl.col("person_id").cast(pl.Int64).cast(pl.Utf8).alias("player_id"),
        (pl.col("season").cast(pl.Int64) - 1).alias("draft_year"),
        pl.col("overall_pick").cast(pl.Int64),
        "player_name",
    )


def season_values(seasons: list[int]) -> pl.DataFrame:
    ss = load_nba_stats_player_season_stats(seasons=seasons).filter(
        (pl.col("season_type") == "regular-season")
        & (pl.col("per_mode") == "totals")
        & (pl.col("measure_type") == "base")
    )
    assert ss.group_by("player_id", "season").len()["len"].max() == 1, "one row per player-season expected"
    return box_vorp(ss)


def box_vorp(ss: pl.DataFrame) -> pl.DataFrame:
    """Per player-season box value above replacement (``vorp``) from season totals (``season`` = END year)."""
    pos = pl.col("fga") + 0.44 * pl.col("fta") + pl.col("tov")
    p = pos.clip(1.0, None)
    rates = ss.with_columns(
        (pl.col("pts") / p * 100).alias("pts100"),
        (pl.col("reb") / p * 100).alias("reb100"),
        (pl.col("ast") / p * 100).alias("ast100"),
        (pl.col("stl") / p * 100).alias("stl100"),
        (pl.col("blk") / p * 100).alias("blk100"),
        (pl.col("tov") / p * 100).alias("tov100"),
        (pl.col("pts") / (2 * (pl.col("fga") + 0.44 * pl.col("fta")).clip(1.0, None))).alias("ts_pct"),
        (pos / pl.col("min").clip(1.0, None) * 100).alias("usg"),
    )
    k = get_constants("nba")
    val = pl.lit(k.box_value_coef[0])
    for f, c in zip(BOX_VALUE_FEATURES, k.box_value_coef[1:], strict=True):
        val = val + pl.col(f).fill_null(0.0) * c
    return rates.select(
        pl.col("player_id").cast(pl.Int64).cast(pl.Utf8),
        pl.col("season").cast(pl.Int64),
        pl.col("min").cast(pl.Float64),
        ((val - k.replacement) * pl.col("min") / 1000.0).alias("vorp"),
    )


def horizon_value(horizon: int = HORIZON) -> pl.Expr:
    """``value_4y`` aggregation: ``vorp`` over the seasons ending ``draft_year + 1 .. draft_year + horizon``.

    Applied per player to post-draft season rows; a season not played adds 0.
    """
    return pl.col("vorp").filter(pl.col("season") <= pl.col("draft_year") + horizon).sum().alias("value_4y")


def corpus(first: int = FIRST_CLASS, last: int = LAST_CLASS) -> pl.DataFrame:
    picks = draft_picks(list(range(first, last + 1)))
    want = list(range(first, LAST_SEASON_START + 1))  # through the 2025-26 season, never a season in progress
    sv = season_values(want)
    assert picks.schema["player_id"] == sv.schema["player_id"] == pl.Utf8
    # a skipped season asset would shift every later season into "rookie" / "soph" and shrink careers;
    # the loader takes START years and stamps each row with the season's END year
    missing = sorted({y + 1 for y in want} - set(sv["season"].unique().to_list()))
    assert not missing, f"season assets missing from the capture: {missing}"
    post = (
        sv.join(picks.select("player_id", "draft_year"), on="player_id")
        .filter(pl.col("season") > pl.col("draft_year"))
        .sort("season")
    )
    agg = post.group_by("player_id").agg(
        pl.col("vorp").sum().alias("career_value"),
        pl.col("vorp").first().alias("rookie_value"),
        pl.col("vorp").get(1, null_on_oob=True).alias("soph_value"),
        pl.col("min").first().alias("rookie_min"),
        horizon_value(),
    )
    labels = ("career_value", "rookie_value", "soph_value", "rookie_min", "value_4y")
    # value_4y is complete only for a class whose fourth season has ended
    assert last + HORIZON <= LAST_SEASON_START + 1, f"class {last} has no complete {HORIZON}-season window"
    return (
        picks.join(agg, on="player_id", how="left")
        .with_columns(pl.col(c).fill_null(0.0) for c in labels)
        .sort("draft_year", "overall_pick")
    )


def post_2019_labels(first: int, last: int) -> pl.DataFrame:
    """Labels for classes after the corpus, for the pre-registered re-gate windows (``REGATE_PREREGISTRATION.md``).

    Same formula and season cut as :func:`corpus`, plus ``first_season`` (END year of the first season
    played, null for a pick who has not played), so a window can drop picks whose second season is unobserved.
    ``value_4y`` is null for a class whose fourth season has not ended. A window touching the 2024-2025
    reserve is refused unless :func:`reserve_guard` allows it.
    """
    reserve_guard(first, last)
    picks = draft_picks(list(range(first, last + 1)))
    want = list(range(first, LAST_SEASON_START + 1))
    sv = season_values(want)
    assert picks.schema["player_id"] == sv.schema["player_id"] == pl.Utf8
    # as in corpus(): a skipped season asset would shift later seasons into "rookie" / "soph"
    missing = sorted({y + 1 for y in want} - set(sv["season"].unique().to_list()))
    assert not missing, f"season assets missing from the capture: {missing}"
    assert sv["season"].max() == LAST_SEASON_START + 1, "a season after 2025-26 leaked into the capture"
    post = (
        sv.join(picks.select("player_id", "draft_year"), on="player_id")
        .filter(pl.col("season") > pl.col("draft_year"))
        .sort("season")
    )
    agg = post.group_by("player_id").agg(
        pl.col("vorp").first().alias("rookie_value"),
        pl.col("vorp").get(1, null_on_oob=True).alias("soph_value"),
        pl.col("min").first().alias("rookie_min"),
        horizon_value(),
        pl.col("season").first().alias("first_season"),
    )
    return (
        picks.join(agg, on="player_id", how="left")
        .with_columns(pl.col(c).fill_null(0.0) for c in ("rookie_value", "soph_value", "rookie_min", "value_4y"))
        # a class whose fourth season has not ended has no value_4y: null, never a truncated sum
        .with_columns(
            pl.when(pl.col("draft_year") + HORIZON <= LAST_SEASON_START + 1)
            .then(pl.col("value_4y"))
            .otherwise(None)
            .alias("value_4y")
        )
        .sort("draft_year", "overall_pick")
    )


def reserve_guard(first: int, last: int, results: Path = REGATE_RESULTS) -> None:
    """Refuse a window touching the 2024-2025 rookie reserve unless rookie_projection passed every holdout gate.

    ``REGATE_PREREGISTRATION.md`` scores the reserve only after a full holdout pass. The owner's 2026-12-15
    override shipped the intervals, not a pass, so it does not unlock the reserve.
    """
    if last < RESERVE[0] or first > RESERVE[1]:
        return
    res = json.loads(results.read_text(encoding="utf-8")) if results.exists() else {}
    if not res.get("models", {}).get("rookie_projection", {}).get("holdout_pass", False):
        raise SystemExit(
            f"classes {first}-{last} touch the {RESERVE[0]}-{RESERVE[1]} rookie reserve, and rookie_projection "
            "has not passed its holdout gates: the reserve stays unscored (REGATE_PREREGISTRATION.md)"
        )


def replay_slices(picks: pl.DataFrame) -> None:
    out = FIXTURE_DIR / "pre_draft_2019"
    out.mkdir(exist_ok=True)
    real = _default_loaders()
    names = picks.with_columns(_nkey("player_name").alias("nkey"))["nkey"].implode()
    recorded: dict[str, list[pl.DataFrame]] = {}

    def keep(key: str, df: pl.DataFrame) -> pl.DataFrame:
        recorded.setdefault(key, []).append(df)
        return df

    rec = {
        "core": lambda seasons: keep("core", real["core"](seasons=seasons)),
        "value": lambda seasons: keep("value", real["value"](seasons=seasons)),
        "ratings": lambda seasons: keep("ratings", real["ratings"](seasons=seasons)),
        "crosswalk": lambda seasons: keep("crosswalk", real["crosswalk"](seasons=seasons)),
        "rapm": lambda seasons: keep("rapm", real["rapm"](seasons=seasons)),
        "euro_stats": lambda comp, start: keep(
            "euro_stats",
            real["euro_stats"](comp, start).with_columns(pl.lit(comp).alias("_comp"), pl.lit(start).alias("_start")),
        ),
    }
    expected = pre_draft_features(picks, rec)
    expected.write_parquet(out / "expected.parquet")

    def cat(key: str) -> pl.DataFrame:
        return pl.concat(recorded[key], how="diagonal_relaxed")

    espn = expected["college_espn_id"].drop_nulls().implode()
    core = cat("core")
    core = core.filter(
        pl.col("athlete_id").cast(pl.Utf8).is_in(espn)
        | (pl.col("draft_year") == REPLAY_CLASS)
        | _nkey("full_name").is_in(names)
    )
    value = cat("value").filter(_nkey("player").is_in(names) | pl.col("player_id").cast(pl.Utf8).is_in(espn))
    teams = value["team_id"].cast(pl.Utf8).unique().implode()
    ratings = cat("ratings").filter(pl.col("team_id").cast(pl.Utf8).is_in(teams))
    cw = cat("crosswalk").filter(pl.col("espn_athlete_id").cast(pl.Utf8).is_in(espn))
    rapm = cat("rapm").filter(pl.col("player_id").cast(pl.Utf8).is_in(cw["ncaa_player_id"].drop_nulls().implode()))
    euro = cat("euro_stats").with_columns(_flip("player_name").alias("_n"))
    euro = euro.filter(_nkey("_n").is_in(names)).drop("_n")
    for key, df in (
        ("core", core),
        ("value", value),
        ("ratings", ratings),
        ("crosswalk", cw),
        ("rapm", rapm),
        ("euro_stats", euro),
    ):
        df.write_parquet(out / f"{key}.parquet")
        print(f"  pre_draft_2019/{key}.parquet: {df.height} rows")
    picks.write_parquet(out / "picks.parquet")
    load_nba_stats_draft(seasons=[REPLAY_CLASS]).write_parquet(out / "draft_raw.parquet")


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--corpus-only", action="store_true", help="skip the 2019 pre-draft replay slices")
    ap.add_argument(
        "--post",
        nargs=2,
        type=int,
        metavar=("FIRST", "LAST"),
        help="write post_<FIRST>_<LAST>.parquet (labels of classes after the corpus) instead of the corpus",
    )
    args = ap.parse_args(argv)
    if args.post:
        first, last = args.post
        assert first > LAST_CLASS, "classes up to 2019 belong in pick_corpus.parquet"
        p = post_2019_labels(first, last)
        p.write_parquet(FIXTURE_DIR / f"post_{first}_{last}.parquet")
        print(f"post_{first}_{last}.parquet: {p.height} picks")
        return
    c = corpus()
    c.write_parquet(FIXTURE_DIR / "pick_corpus.parquet")
    print(f"pick_corpus.parquet: {c.height} picks, classes {c['draft_year'].min()}-{c['draft_year'].max()}")
    if not args.corpus_only:
        replay_slices(draft_picks([REPLAY_CLASS]))


if __name__ == "__main__":
    main()
