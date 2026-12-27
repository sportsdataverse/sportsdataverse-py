"""Does the play-text completion model read our own ESPN plays as it reads nflverse's? The rule is in ``PLAN_OWN_PLAYS.md``.

Reads two folders of already downloaded files and stops if one is missing. The model is fitted on nflverse's plays only.

Usage::

    uv run python -m tools.models.nfl_game_state_completion.own_plays --plays <nflverse dir> --ours <espn_nfl_pbp dir>
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
from typing import Any

import polars as pl

from tools.models.nfl_game_state_completion import study

SEASONS = (2023, 2024, 2025, 2026)
KEY = ["game_id", "play_id"]
FACTS = {"y": "completion", "deep": "deep", "middle": "middle", "qb_hit": "hit"}
MIN_FOUND, MAX_EXTRA, MIN_SAME = 0.995, 0.005, 0.995
MAX_MEAN_GAP, NEAR_CHANCE, MIN_NEAR_CHANCE = 0.003, 0.02, 0.99
MIN_CORR, NEAR_GAME, MIN_NEAR_GAMES = 0.99, 0.01, 0.95

COLUMNS = {
    "nflverse_game_id": pl.String,
    "game_id": pl.String,
    "id": pl.String,
    "season": pl.Int32,
    "pass_attempt": pl.Boolean,
    "sack": pl.Boolean,
    "qb_spike": pl.Int64,
    "completion": pl.Float64,
    "passer_player_id": pl.Int64,
    "down": pl.Float64,
    "distance": pl.Float64,
    "start.yardsToEndzone": pl.Float64,
    "pos_score_diff_start": pl.Float64,
    "start.adj_TimeSecsRem": pl.Float64,
    "start.is_home": pl.Float64,
    "period": pl.Float64,
    "pass_length": pl.String,
    "pass_location": pl.String,
    "qb_hit": pl.Float64,
}


def our_passes(plays: pl.DataFrame) -> pl.DataFrame:
    """Every pass thrown in our plays, with the columns ``study.passes`` gives nflverse's.

    ``two_point_attempt`` is not a filter: our row of a touchdown throw also carries the try that followed it.
    """
    rows = plays.select(pl.col(c).cast(t) for c, t in COLUMNS.items()).filter(
        pl.col("pass_attempt").fill_null(value=False),
        ~pl.col("sack").fill_null(value=False),
        pl.col("qb_spike").fill_null(0) == 0,
    )
    down, togo = pl.col("down"), pl.col("distance")
    return rows.select(
        pl.col("nflverse_game_id").alias("game_id"),
        pl.col("id").str.strip_prefix(pl.col("game_id")).cast(pl.Float64).alias("play_id"),
        "season",
        pl.col("passer_player_id").alias("passer"),
        pl.col("completion").alias("y"),
        "down",
        "distance",
        pl.col("start.yardsToEndzone").alias("yards_to_goal"),
        pl.col("pos_score_diff_start").alias("score_diff"),
        pl.col("start.adj_TimeSecsRem").alias("seconds_remaining"),
        pl.col("start.is_home").alias("is_home"),
        "period",
        (((down == 2) & (togo >= 8)) | ((down >= 3) & (togo >= 5))).cast(pl.Float64).alias("passing_down"),
        pl.col("season").is_between(2014, 2017).cast(pl.Float64).alias("era_2014_2017"),
        (pl.col("season") >= 2018).cast(pl.Float64).alias("era_since_2018"),
        (pl.col("pass_length") == "deep").cast(pl.Float64).alias("deep"),
        (pl.col("pass_location") == "middle").cast(pl.Float64).alias("middle"),
        "qb_hit",
    ).sort(KEY)


def chances(rows: pl.DataFrame, past: pl.DataFrame, season: int) -> pl.DataFrame:
    """``rows`` of one season with the model's chance ``p`` and the table's, both from nflverse's earlier seasons."""
    contender = next(c for c in study.PARTS["play_text"].contenders if c.name == "words_and_hit")
    model = study.fit(past, contender, season, max(study.TREES))
    keys = [*study.WORDS, "qb_hit"]
    constant = float(past.filter(pl.col("season") == season - 1)["y"].mean())  # type: ignore[arg-type]
    table = study.rates(past, season, keys, "table")
    return (
        rows.with_columns(pl.Series("p", model.predict(study.matrix(rows, contender.features)), dtype=pl.Float64))
        .join(table, on=keys, how="left", nulls_equal=True, maintain_order="left")
        .with_columns(pl.col("table").fill_null(constant))
    )


def games(rows: pl.DataFrame) -> pl.DataFrame:
    """One row a game and passer: throws, completion percentage, and CPOE by the model and by the table."""
    return (
        rows.filter(pl.col("passer").is_not_null())
        .group_by("game_id", "season", "passer")
        .agg(
            pl.len().alias("attempts"),
            pl.col("y").mean().alias("completion"),
            (pl.col("y") - pl.col("p")).mean().alias("cpoe"),
            (pl.col("y") - pl.col("table")).mean().alias("cpoe_table"),
        )
    )


def match_games(theirs: pl.DataFrame, ours: pl.DataFrame) -> pl.DataFrame:
    """nflverse's passer games with ours beside them, null where we have none."""
    shared = (
        theirs.select(*KEY, "passer")
        .join(ours.select(*KEY, pl.col("passer").alias("our_passer")), on=KEY)
        .drop_nulls()
        .group_by("game_id", "passer", "our_passer")
        .len()
        .sort("game_id", "our_passer", "len", "passer", descending=[False, False, True, False])
        .unique(["game_id", "our_passer"], keep="first")
        .sort("game_id", "passer", "len", "our_passer", descending=[False, False, True, False])
        .unique(["game_id", "passer"], keep="first")
    )
    depth = theirs.group_by("game_id", "passer").agg(pl.col("cpoe_with_depth").mean())
    mine = games(ours).rename({"passer": "our_passer"}).drop("season")
    return (
        games(theirs)
        .filter(pl.col("attempts") >= study.MIN_ATTEMPTS)
        .join(depth, on=["game_id", "passer"])
        .join(shared.drop("len"), on=["game_id", "passer"], how="left")
        .join(mine, on=["game_id", "our_passer"], how="left", suffix="_ours")
        .sort("game_id", "passer")
    )


def same_games(box: pl.DataFrame, name: str) -> dict[str, float]:
    """How closely our passer games follow nflverse's for one version of CPOE."""
    found = box.filter(pl.col(f"{name}_ours").is_not_null())
    a, b = found[name].to_numpy(), found[f"{name}_ours"].to_numpy()
    near = float((abs(a - b) <= NEAR_GAME).sum()) / box.height
    return {"corr": study.corr(a, b), "near": near, "largest_gap": float(abs(a - b).max())}


def compare(theirs: pl.DataFrame, ours: pl.DataFrame) -> dict[str, Any]:
    """Every part of the rule on the scored throws of both sources, over the games that both hold."""
    held = set(theirs["game_id"]) & set(ours["game_id"])
    dropped = {
        "only_nflverse": sorted(set(theirs["game_id"]) - held),
        "only_ours": sorted(set(ours["game_id"].drop_nulls()) - held),
        "our_throws_without_game": int(ours["game_id"].null_count()),
    }
    theirs, ours = (d.filter(pl.col("game_id").is_in(held)) for d in (theirs, ours))
    both = theirs.join(ours, on=KEY, suffix="_ours")
    if both.select(KEY).is_duplicated().any():
        raise ValueError("a play id is not unique")
    gap = (pl.col("p") - pl.col("p_ours")).abs()
    seasons = {}
    for season in SEASONS:
        now = pl.col("season") == season
        a, b, s = theirs.filter(now), ours.filter(now), both.filter(now)
        seasons[str(season)] = {
            "games": a["game_id"].n_unique(),
            "throws": a.height,
            "found": s.height / a.height,
            "extra": 1 - s.height / b.height,
            "same": {
                n: float(s.select(pl.col(c).eq_missing(pl.col(f"{c}_ours")).mean()).item()) for c, n in FACTS.items()
            },
            "same_situation": {
                c: float(s.select(pl.col(c).eq_missing(pl.col(f"{c}_ours")).mean()).item()) for c in study.FEATURES
            },
            "chance_mean_gap": float(s.select(gap.mean()).item()),
            "chance_near": float(s.select((gap <= NEAR_CHANCE).mean()).item()),
        }
    box = match_games(theirs, ours)
    versions = {n: same_games(box, n) for n in ("cpoe", "cpoe_table")}
    last = box.filter(
        pl.col("season") == max(SEASONS), pl.col("our_passer").is_not_null(), pl.col("cpoe_with_depth").is_not_null()
    )
    depth = last["cpoe_with_depth"].to_numpy()
    agrees = {
        n: study.corr(last[n].to_numpy(), depth) for v in ("completion", "cpoe", "cpoe_table") for n in (v, f"{v}_ours")
    }
    each = seasons.values()
    rule = {
        "same_throws": all(s["found"] >= MIN_FOUND and s["extra"] <= MAX_EXTRA for s in each),
        "same_facts": all(min(s["same"].values()) >= MIN_SAME for s in each),
        "same_chance": all(s["chance_mean_gap"] <= MAX_MEAN_GAP and s["chance_near"] >= MIN_NEAR_CHANCE for s in each),
        "same_passer_games": versions["cpoe"]["corr"] >= MIN_CORR and versions["cpoe"]["near"] >= MIN_NEAR_GAMES,
        "earns_its_place": agrees["cpoe_ours"] - agrees["completion_ours"] >= study.MIN_GAIN,
    }
    return {
        "games_dropped": dropped,
        "seasons": seasons,
        "passer_games": {"count": box.height, "unmatched": int(box["our_passer"].null_count()), **versions},
        "agreement_with_depth": {"count": last.height, **agrees},
        "rule": rule,
        "verdict": "pass" if all(rule.values()) else "fail",
    }


def main() -> None:
    """Fit on nflverse's plays, score both sources, write ``result_own_plays.json``."""
    ap = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    ap.add_argument("--plays", type=Path, required=True, help="folder of nflverse play_by_play_<season>.parquet files")
    ap.add_argument(
        "--ours", type=Path, required=True, help="folder of espn_nfl_pbp play_by_play_<season>.parquet files"
    )
    args = ap.parse_args()
    rows, hashes = study.load(args.plays, range(study.FIRST_SEASON, max(SEASONS) + 1))
    theirs, ours, our_hashes = [], [], {}
    for season in SEASONS:
        path = args.ours / f"play_by_play_{season}.parquet"
        our_hashes[path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
        mine = our_passes(pl.read_parquet(path, columns=list(COLUMNS)))
        theirs.append(chances(rows.filter(pl.col("season") == season), rows, season))
        ours.append(chances(mine, rows, season))
    result = {
        "source": "nflverse-data release pbp and sportsdataverse-data release espn_nfl_pbp, read December 26, 2026 (ET)",
        "sha256": {"nflverse": hashes, "ours": our_hashes},
        **compare(pl.concat(theirs), pl.concat(ours)),
    }
    (study.HERE / "result_own_plays.json").write_text(json.dumps(result, indent=1) + "\n", encoding="utf-8")
    print(json.dumps({k: v for k, v in result.items() if k != "sha256"}, indent=1))


if __name__ == "__main__":
    main()
