"""Pick and score the average-runner baseline of ``mlb_baserunning_value``, and score ``mlb_stolen_base_value``.

Reads the published files only (``load_mlb_statcast``, ``load_mlb_runners`` and
``load_mlb_savant_leaderboard``), regular season. The rule was fixed on 2026-12-21, before 2024 was
scored: the candidate with the highest mean Pearson with ``runner_runs`` of Savant's baserunning
board over 2021-2023 ships, and 2024 is scored once with it. The stolen-base value was picked the
same way against ``runs_stolen_on_running_act`` of the basestealing board.

``--score`` prints the shipped functions' numbers for the seasons given. ``--candidates`` prints
every baseline that was compared. ``--write-fixtures`` rebuilds the two 2024 files the tests read.

Usage::

    uv run python tools/models/mlb_fielding/baserunning_baseline.py --candidates 2021 2022 2023
    uv run python tools/models/mlb_fielding/baserunning_baseline.py --score 2024
    uv run python tools/models/mlb_fielding/baserunning_baseline.py --write-fixtures
"""

from __future__ import annotations

import argparse
import itertools
from pathlib import Path

import polars as pl

from sportsdataverse.mlb.mlb_loaders import load_mlb_runners, load_mlb_statcast
from sportsdataverse.mlb.mlb_loaders_extra import load_mlb_savant_leaderboard
from sportsdataverse.mlb.mlb_baserunning import _REQUIRED_COLS, advancement_opportunities, mlb_baserunning_value
from sportsdataverse.mlb.mlb_run_values import RUN_VALUES
from sportsdataverse.mlb.mlb_stolen_base import mlb_stolen_base_value

FIXTURES = Path(__file__).resolve().parents[3] / "tests" / "fixtures" / "mlb_fielding"
FIXTURE_SEASON = 2024
#: Kept whole in the fixture, for the plays that must give no opportunity: a steal during the next
#: plate appearance (744810), walk-off singles (744882, 744971) and a pinch runner (744971).
WHOLE_GAMES = [744810, 744878, 744882, 744971]
THREE_TYPES = ["first_to_third", "second_to_home", "tag_up"]
SIX_TYPES = [*THREE_TYPES, "first_to_home", "tag_up_second", "tag_up_first"]
PLAY = ["opp_type", "two_outs"]
BASELINES = {
    "own speed": ["opp_type", "speed_b"],
    "play type": ["opp_type"],
    "+ two outs": PLAY,
    "+ fielder": [*PLAY, "hit_location"],
    "+ distance": [*PLAY, "hit_location", "distance_b"],
    "+ fielder, own speed": [*PLAY, "hit_location", "speed_b"],
}


def _key(column: str) -> pl.Expr:
    return pl.col(column).cast(pl.Int64).cast(pl.Utf8)


def regular_season(season: int) -> pl.DataFrame:
    """The season's regular-season pitches, with the columns the extraction and the steals need."""
    return (
        load_mlb_statcast([season])
        .filter(pl.col("game_type") == "R")
        .select(*_REQUIRED_COLS, pl.col("game_date").cast(pl.Utf8).str.slice(0, 10), "fielder_2")
    )


def board(name: str, season: int, key: str, *columns: str) -> pl.DataFrame:
    return load_mlb_savant_leaderboard(name, [season]).select(_key(key).alias("runner_id"), *columns)


def sprint_speed(season: int) -> pl.DataFrame:
    return board("sprint_speed", season, "player_id", "sprint_speed").unique("runner_id", keep="first")


def movements(season: int) -> pl.DataFrame:
    """StatsAPI's runner records, keyed like the pitches."""
    return load_mlb_runners([season]).with_columns(
        (pl.col("at_bat_index") + 1).alias("at_bat_number"), _key("runner_id").alias("runner_id")
    )


def agreement(opps: pl.DataFrame, season: int) -> float:
    """Share of the extracted outcomes that StatsAPI's runner records confirm."""
    key = ["game_pk", "at_bat_number", "runner_id"]
    truth = (
        movements(season)
        .with_row_index("order")
        .group_by(key)
        .agg(pl.col("end_base").sort_by("order").last(), pl.col("is_out").any())
    )
    reached = {
        "first_to_third": ["3B", "score"],
        "tag_up_second": ["3B", "score"],
        "tag_up_first": ["2B", "3B", "score"],
    }
    took = pl.any_horizontal(
        (pl.col("opp_type") == t) & pl.col("end_base").is_in(reached.get(t, ["score"])) for t in SIX_TYPES
    )
    said = pl.when("is_out").then(pl.lit("out")).when(took).then(pl.lit("advanced")).otherwise(pl.lit("held"))
    paired = opps.join(truth, on=key, how="left")
    # An unmatched movement is not evidence that the runner held the base.
    confirmed = pl.col("is_out").is_not_null() & (pl.col("outcome") == said)
    agreement_rate = paired.select(confirmed.mean()).item()
    if agreement_rate is None:
        raise ValueError("No baserunning opportunities to compare")
    return float(agreement_rate)


def steal_attempts(season: int, pitches: pl.DataFrame) -> pl.DataFrame:
    """Every steal of second, third or home that StatsAPI records, with the catcher of the plate appearance."""
    parts = r"^r_(stolen_base|caught_stealing)_(2b|3b|home)$"
    behind_the_plate = (
        pitches.sort("game_pk", "at_bat_number", "pitch_number")
        .group_by("game_pk", "at_bat_number")
        .agg(pl.col("game_date").last().str.to_date(), _key("fielder_2").last().alias("catcher_id"))
    )
    return (
        movements(season)
        .with_columns(
            pl.col("movement_reason").str.extract(parts, 1).alias("what"),
            pl.col("movement_reason").str.extract(parts, 2).str.to_uppercase().alias("base"),
        )
        .drop_nulls("what")
        .join(behind_the_plate, on=["game_pk", "at_bat_number"], how="inner", maintain_order="left")
        .select(
            "game_date",
            "runner_id",
            "catcher_id",
            "base",
            pl.when(pl.col("what") == "stolen_base")
            .then(pl.lit("success"))
            .otherwise(pl.lit("caught"))
            .alias("outcome"),
        )
    )


def pearson(mine: pl.DataFrame, column: str, savant: pl.DataFrame, target: str) -> tuple[float, int]:
    both = mine.join(savant, on="runner_id", how="inner")
    return both.select(pl.corr(column, target)).item(), both.height


def candidate(
    opps: pl.DataFrame, types: list[str], cell: list[str], out_cost: float, prior: float = 20.0
) -> pl.DataFrame:
    """One candidate's value per runner; the shipped one is all six types, ``+ distance`` and the ``cs`` cost."""
    scored = opps.filter(pl.col("opp_type").is_in(types)).with_columns(
        pl.when(pl.col("outcome") == "advanced")
        .then(RUN_VALUES["extra_base"])
        .when(pl.col("outcome") == "out")
        .then(out_cost)
        .otherwise(0.0)
        .alias("runs")
    )
    parent = PLAY if len(cell) > 2 else cell
    pulled = (pl.col("runs").sum().over(cell) + prior * pl.col("runs").mean().over(parent)) / (
        pl.len().over(cell) + prior
    )
    return scored.with_columns((pl.col("runs") - pulled).alias("value")).group_by("runner_id").agg(pl.sum("value"))


def compare_candidates(seasons: list[int]) -> None:
    data = {}
    for season in seasons:
        opps = advancement_opportunities(regular_season(season)).join(sprint_speed(season), on="runner_id", how="left")
        data[season] = (
            opps.with_columns(
                (pl.col("outs") == 2).alias("two_outs"),
                (pl.col("hit_distance_sc") // 25.0).alias("distance_b"),
                pl.col("sprint_speed").floor().alias("speed_b"),
            ),
            board("baserunning", season, "entity_id", "runner_runs"),
        )
    for (label, types), (name, cell), cost in itertools.product(
        {"three types": THREE_TYPES, "six types": SIX_TYPES}.items(), BASELINES.items(), (0.0, RUN_VALUES["cs"])
    ):
        r = [pearson(candidate(o, types, cell, cost), "value", b, "runner_runs")[0] for o, b in data.values()]
        print(f"{label:12s} {name:22s} out {cost:+.3f}  mean {sum(r) / len(r):.3f}  ", *(f"{x:.3f}" for x in r))


def score_shipped(seasons: list[int]) -> None:
    for season in seasons:
        pitches, speed = regular_season(season), sprint_speed(season)
        opps = advancement_opportunities(pitches)
        print(f"{season}: {opps.height} opportunities, {agreement(opps, season):.2%} as StatsAPI records them")
        for name, key, target in (
            ("baserunning_run_value", "player_id", "runner_runs_xb"),
            ("baserunning", "entity_id", "runner_runs"),
        ):
            savant = board(name, season, key, target)
            for label, value in (
                ("average runner", mlb_baserunning_value(pitches)),
                ("own speed", mlb_baserunning_value(pitches, speed)),
            ):
                r, n = pearson(value, "baserunning_runs", savant, target)
                print(f"  extra bases, {label:14s} vs {target:15s} r {r:.3f} (n {n})")
        catchers = (
            load_mlb_savant_leaderboard("poptime", [season])
            .select(_key("entity_id").alias("catcher_id"), "pop_2b_sba")
            .unique("catcher_id", keep="first")
        )
        attempts = steal_attempts(season, pitches)
        steals = mlb_stolen_base_value(attempts, speed, catchers)
        savant = board("basestealing_run_value", season, "player_id", "runs_stolen_on_running_act")
        for column in ("sb_run_value", "sb_runs_above_expected"):
            r, n = pearson(steals, column, savant, "runs_stolen_on_running_act")
            print(f"  steals ({attempts.height} attempts), {column} r {r:.3f} (n {n})")


def fixture_pitches(pitches: pl.DataFrame) -> pl.DataFrame:
    """The pitches the extraction reads: each play with a chance, and the first pitch after it; plus the whole games."""
    opps = advancement_opportunities(pitches).select("game_pk", "at_bat_number").unique()
    pa_key = ["game_pk", "at_bat_number"]
    rows = pitches.select(_REQUIRED_COLS).sort([*pa_key, "pitch_number"])
    first = rows.unique(pa_key, keep="first", maintain_order=True)
    ends = rows.filter(pl.col("events").is_not_null()).unique(pa_key, keep="last", maintain_order=True)
    follows = (
        first.select(pa_key)
        .with_columns(pl.col("at_bat_number").shift(1).over("game_pk").alias("played"))
        .join(opps.rename({"at_bat_number": "played"}), on=["game_pk", "played"], how="semi")
    )
    whole = pl.col("game_pk").is_in(WHOLE_GAMES)
    kept = pl.concat(
        [ends.join(opps, on=pa_key, how="semi"), first.join(follows, on=pa_key, how="semi"), rows.filter(whole)]
    )
    # `des` is long and only the plays' own is read
    a_chance = pl.struct(pa_key).is_in(opps.select(pl.struct(pa_key)).to_series().implode())
    text = pl.when(a_chance | whole).then("des")
    return (
        kept.unique([*pa_key, "pitch_number"], maintain_order=True).with_columns(text).sort([*pa_key, "pitch_number"])
    )


def write_fixtures() -> None:
    pitches = regular_season(FIXTURE_SEASON)
    small = fixture_pitches(pitches)
    order = ["game_pk", "at_bat_number", "runner_id", "opp_type"]
    whole, cut = advancement_opportunities(pitches).sort(order), advancement_opportunities(small).sort(order)
    if not cut.equals(whole):
        raise RuntimeError(f"the cut pitches give {cut.height} opportunities, the season {whole.height}")
    small.write_parquet(
        FIXTURES / f"baserunning_plays_{FIXTURE_SEASON}.parquet", compression="zstd", compression_level=19
    )
    steal_attempts(FIXTURE_SEASON, pitches).write_parquet(
        FIXTURES / f"steal_attempts_{FIXTURE_SEASON}.parquet", compression="zstd", compression_level=19
    )
    print(f"{small.height} pitches kept of {pitches.height}, the same {whole.height} opportunities")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--candidates", nargs="+", type=int, metavar="SEASON", default=[])
    parser.add_argument("--score", nargs="+", type=int, metavar="SEASON", default=[])
    parser.add_argument("--write-fixtures", action="store_true")
    args = parser.parse_args()
    if args.candidates:
        compare_candidates(args.candidates)
    if args.score:
        score_shipped(args.score)
    if args.write_fixtures:
        write_fixtures()


if __name__ == "__main__":
    main()
