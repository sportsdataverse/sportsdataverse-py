# tools/fit_hockeytech_xg.py
"""Fit the expected goals model of the AHL, OHL, QMJHL and ECHL (``sportsdataverse/hockeytech/models/hockeytech_xg.ubj``).

``fetch`` saves a season's play-by-play of each league, one request a second, with the schedule's teams in place of a
game-summary request per game. Raw answers are kept, so a second run asks only for what is missing.

``fit`` trains on every season but the last, scores the last one, and writes the booster only when it beats a logistic
regression on distance and angle, fitted per league on the same seasons, by more than two standard errors (clustered by
game) of log loss in all four leagues. The booster it writes is then fitted on every season, the last included. It also
prints the goals per penalty shot and per shot at an empty net that ``_shot_model`` holds as constants.

Usage::

    uv run python tools/fit_hockeytech_xg.py fetch --dir <plays> --seasons 2025 2026
    uv run python tools/fit_hockeytech_xg.py fit --dir <plays> --seasons 2025 2026
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import importlib.util
import json
import time
import zlib
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl
import xgboost as xgb

from sportsdataverse.hockeytech import LEAGUES, enrich_pbp, hockeytech_api
from sportsdataverse.hockeytech._family import build_family
from sportsdataverse.hockeytech._parsers import parse_pbp
from sportsdataverse.hockeytech._shot_model import FEATURE_NAMES, SHOT_LEAGUES, as_matrix, shot_inputs
from sportsdataverse.hockeytech._strength import game_strength, with_clock

# the CR1 SE of tools/models/lifecycle/retire.py: tools/models is not a package
_spec = importlib.util.spec_from_file_location("lifecycle_retire", Path(__file__).parent / "models/lifecycle/retire.py")
assert _spec is not None and _spec.loader is not None
retire = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(retire)

MODEL = Path(__file__).parents[1] / "sportsdataverse" / "hockeytech" / "models" / "hockeytech_xg.ubj"
PARAMS = {
    "objective": "binary:logistic",
    "tree_method": "hist",
    "max_depth": 4,
    "eta": 0.05,
    "min_child_weight": 20,
    "subsample": 0.8,
    "colsample_bytree": 0.8,
    "seed": 37,
    "nthread": 2,
}
FOLDS = 5
LAST_MINUTES = 3360  # the last four minutes of regulation, where an empty net is an extra attacker's


def game_plays(raw: Any, game: dict[str, Any], league: str) -> pl.DataFrame:
    """One game's ``{league}_pbp`` frame from a saved answer and its schedule row."""
    summary = {
        "meta": {
            "home_team": game["home_team_id"],
            "visiting_team": game["away_team_id"],
            "date_played": game["game_date"][:10],
            "season_id": game["season_id"],
        },
        "home": {"name": game["home_team"]},
        "visitor": {"name": game["away_team"]},
    }
    plays = parse_pbp(raw, pbp_style=LEAGUES[league].pbp_style, game_id=game["game_id"])
    if plays.height == 0:
        return plays
    return enrich_pbp(plays, league, game["game_id"], meta_payload={"GC": {"Gamesummary": summary}}, shifts_payload={})


def _saved(path: Path) -> Any:
    """The feed's answer saved at ``path``, or ``None`` when there is none or it cannot be read."""
    try:
        return json.loads(gzip.decompress(path.read_bytes()))
    except (FileNotFoundError, EOFError, zlib.error, gzip.BadGzipFile, ValueError):
        return None


def fetch(args: argparse.Namespace) -> None:
    for league in SHOT_LEAGUES:
        for season in args.seasons:
            raw_dir = Path(args.dir) / league / str(season)
            raw_dir.mkdir(parents=True, exist_ok=True)
            games = build_family(league)[f"{league}_schedule"](season=season)
            frames = []
            for game in games.filter(pl.col("game_status").str.starts_with("Final")).iter_rows(named=True):
                saved = raw_dir / f"{game['game_id']}.json.gz"
                answer = _saved(saved)
                if answer is None:
                    time.sleep(1)
                    query = {"game_id": game["game_id"], "league_id": ""}
                    answer = hockeytech_api(league, "statviewfeed", "gameCenterPlayByPlay", query)
                    part = saved.with_suffix(".part")  # a write cut short must not pass for a saved game
                    part.write_bytes(gzip.compress(json.dumps(answer).encode()))
                    part.replace(saved)
                plays = game_plays(answer, game, league)
                if not plays.height:  # a final without plays: ask again next time
                    saved.unlink()
                    print(league, season, "no plays for game", game["game_id"], flush=True)
                if plays.height:
                    frames.append(plays)
            out = pl.concat(frames, how="diagonal_relaxed")
            out.write_parquet(Path(args.dir) / f"{league}_{season}.parquet")
            print(league, season, len(frames), "games", out.height, "plays", flush=True)


def season_inputs(league: str, season: int, args: argparse.Namespace) -> tuple[pl.DataFrame, dict[str, int]]:
    """The model's rows of one league and season, and its counts of penalty shots and shots at an empty net."""
    pbp = pl.read_parquet(Path(args.dir) / f"{league}_{season}.parquet")
    plays, _ = game_strength(with_clock(pbp), LEAGUES[league].ot_period_length)
    inputs = shot_inputs(plays).filter(pl.col("distance").is_not_null())
    awarded = plays.filter(pl.col("event") == "penaltyshot")
    shots = plays.filter(pl.col("event") == "shot")
    guarded = pl.when("_home").then("_away_net").otherwise("_home_net").is_not_null()
    late = pl.col("_t").is_between(LAST_MINUTES, 3600)
    counts = {
        "penalty_shots": awarded.height,
        "penalty_goals": awarded.filter(pl.col("goal") == True).height,
        "empty_goals": plays.filter(late & (pl.col("event") == "goal") & (pl.col("empty_net") == "1")).height,
        "empty_saves": shots.filter(late & guarded.not_() & (pl.col("goal") == False)).height,
    }
    return inputs, counts


def train(x: np.ndarray, goal: np.ndarray, game: np.ndarray) -> xgb.Booster:
    """Fit with the number of rounds that five folds of whole games choose."""
    data = xgb.DMatrix(x, goal, feature_names=list(FEATURE_NAMES))
    fold: np.ndarray = game % FOLDS
    parts = [(np.where(fold != k)[0], np.where(fold == k)[0]) for k in range(FOLDS)]
    history = xgb.cv(PARAMS, data, 1500, folds=parts, early_stopping_rounds=30, metrics="logloss")
    return xgb.train(PARAMS, data, len(history))


def log_loss(chance: np.ndarray, goal: np.ndarray) -> np.ndarray:
    return -(goal * np.log(chance) + (1 - goal) * np.log(1 - chance))


def beats_baseline(league: str, model: xgb.Booster, before: pl.DataFrame, last: pl.DataFrame) -> bool:
    """Score one league's last season against distance and angle alone."""
    from sklearn.linear_model import LogisticRegression
    from sklearn.metrics import roc_auc_score

    plain = LogisticRegression(max_iter=1000).fit(before["distance", "angle"].to_numpy(), before["goal"].to_numpy())
    baseline = plain.predict_proba(last["distance", "angle"].to_numpy())[:, 1]
    ours = model.predict(xgb.DMatrix(as_matrix(last, league), feature_names=list(FEATURE_NAMES)))
    goal = last["goal"].cast(pl.Float64).to_numpy()
    gain = log_loss(ours, goal) - log_loss(baseline, goal)
    mean, se = gain.mean(), retire.cr1_se(gain, last["game_id"].to_numpy())
    print(
        f"{league}: {len(goal)} shots, log loss {log_loss(ours, goal).mean():.5f}, against distance and angle "
        f"{mean:+.5f} (se {se:.5f}), AUC {roc_auc_score(goal, ours):.4f}, xG per goal {ours.sum() / goal.sum():.3f}"
    )
    return bool(mean + 2 * se < 0)


def write_card(path: Path, early: list[int], last: int) -> None:
    """The booster's card, beside it: its inputs, seasons and hash, read back from the file that ships."""
    model = xgb.Booster(model_file=str(path))
    card = {
        "model_type": "hockeytech_shot_xg",
        "features": model.feature_names,
        "num_boost_round": model.num_boosted_rounds(),
        "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        "training_seasons": [*early, last],
        "gate_training_seasons": early,
        "gate_holdout_season": last,
        "leagues": list(SHOT_LEAGUES),
        "fitting_script": "tools/fit_hockeytech_xg.py",
        "source": "The gate fits the earlier seasons and scores the holdout; the shipped booster is refitted on both",
    }
    path.with_suffix(".card.json").write_text(json.dumps(card, indent=2) + "\n", encoding="utf-8", newline="\n")


def fit(args: argparse.Namespace) -> None:
    *early, last = sorted(set(args.seasons))
    if not early:
        raise SystemExit("fit needs two seasons or more: the last one tests the others")
    rows: dict[tuple[str, int], pl.DataFrame] = {}
    totals = dict.fromkeys(("penalty_shots", "penalty_goals", "empty_goals", "empty_saves"), 0)
    for league in SHOT_LEAGUES:
        for season in (*early, last):
            rows[league, season], counts = season_inputs(league, season, args)
            totals = {k: v + counts[k] for k, v in totals.items()}

    def fitted(seasons: list[int]) -> xgb.Booster:
        parts = [(league, rows[league, season]) for league in SHOT_LEAGUES for season in seasons]
        return train(
            np.vstack([as_matrix(part, league) for league, part in parts]),
            np.concatenate([part["goal"].cast(pl.Float64).to_numpy() for _, part in parts]),
            np.concatenate([part["game_id"].to_numpy() for _, part in parts]),
        )

    tested = fitted(early)
    passed = [
        beats_baseline(league, tested, pl.concat([rows[league, s] for s in early]), rows[league, last])
        for league in SHOT_LEAGUES
    ]
    print(f"PENALTY_SHOT_XG {totals['penalty_goals'] / totals['penalty_shots']:.3f}, EMPTY_NET_XG "
          f"{totals['empty_goals'] / (totals['empty_goals'] + totals['empty_saves']):.3f}", totals)  # fmt: skip
    if not all(passed):
        raise SystemExit("the model does not beat distance and angle in every league: nothing written")
    model = fitted([*early, last])
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    model.save_model(out)
    write_card(out, early, last)
    print("wrote", out, model.num_boosted_rounds(), "rounds", out.stat().st_size, "bytes")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("step", choices=("fetch", "fit"))
    parser.add_argument("--dir", required=True, help="where the play-by-play is kept")
    parser.add_argument("--seasons", type=int, nargs="+", required=True, help="END years")
    parser.add_argument("--out", default=str(MODEL))
    args = parser.parse_args()
    {"fetch": fetch, "fit": fit}[args.step](args)


if __name__ == "__main__":
    main()
