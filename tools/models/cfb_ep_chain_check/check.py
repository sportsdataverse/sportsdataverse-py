"""Check the college expected points model against an absorbing Markov chain built from play counts.

The rule was written first, in ``PLAN.md`` beside this file. Run from the repository root::

    uv run python -m tools.models.cfb_ep_chain_check.check --pbp-dir <dir of play_by_play_YYYY.parquet>

It writes ``result.json`` and ``states.csv`` beside this file. Nothing else reads them.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import numpy as np
import polars as pl

from sportsdataverse.cfb.model_vars import ep_class_to_score_mapping, ep_final_names

HERE = Path(__file__).parent
POINTS = np.array([ep_class_to_score_mapping[k] for k in range(7)], dtype=np.float64)
#: The class of the same event seen by the other team: touchdown for <-> touchdown against, and so on.
SWAP = np.array([1, 0, 3, 2, 5, 4, 6])
NO_SCORE = 6
SEASONS = range(2014, 2026)
MIN_PLAYS = 500
REPS = 200
SEED = 20261226
EP_GAP = 0.25
CLASS_GAP = 0.030
PLAY_SHARE = 0.05
MIX_GAP = 0.010
MIX_EP_GAP = 0.10
CLASS_NAMES = ["td_for", "td_against", "fg_for", "fg_against", "safety_for", "safety_against", "no_score"]

DISTANCE_EDGES = np.array([4, 7, 10, 11])
YARD_EDGES = np.array([5, 11, 21, 31, 41, 51, 61, 71, 81, 91])
#: Seconds left in the half: under 2 minutes, 2 to 5, 5 to 15, more than 15.
TIME_EDGES = np.array([120, 300, 900])
N_DIST, N_YARD, N_TIME = len(DISTANCE_EDGES) + 1, len(YARD_EDGES) + 1, len(TIME_EDGES) + 1
N_STATES = 4 * N_DIST * N_YARD * N_TIME

NOT_A_STATE = r"(?i)kickoff|timeout|two point|2pt|extra point|end of|end period|coin toss"
#: A try and any penalties around it take at most this many rows between a score and the kickoff that follows.
LONGEST_TRY = 5
COLUMNS = [
    "game_id",
    "season",
    "game_play_number",
    "period",
    "type.text",
    "start.down",
    "start.distance",
    "start.yardsToEndzone",
    "start.TimeSecsRem",
    "start.pos_team.id",
    "pos_score_diff_start",
    "homeTeamId",
    "homeScore",
    "awayScore",
    "EP_start",
]


def state_index(down: np.ndarray, distance: np.ndarray, yards: np.ndarray, seconds: np.ndarray) -> np.ndarray:
    """Number of each play's state: down, distance bucket, yard-line bucket, time bucket.

    Example:
        First and 10 at a team's own 25 with 20 minutes left::

            state_index(np.array([1]), np.array([10]), np.array([75]), np.array([1200]))
    """
    d = np.digitize(distance, DISTANCE_EDGES)
    y = np.digitize(yards, YARD_EDGES)
    t = np.digitize(seconds, TIME_EDGES, right=True)
    return (((down - 1) * N_DIST + d) * N_YARD + y) * N_TIME + t


def score_class(points: np.ndarray) -> np.ndarray:
    """Class of a score by the team that made it: 0 touchdown, 2 field goal, 4 safety, -1 not a single score."""
    out = np.full(points.shape, -1)
    out[(points >= 6) & (points <= 8)] = 0
    out[points == 3] = 2
    out[points == 2] = 4
    return out


def not_a_down(d: pl.DataFrame) -> pl.Series:
    """Tries, and flags on a try or a kickoff, that the feed files as an ordinary down.

    A flag thrown between a score and the next kickoff is filed as a first down, mostly at the receiving team's 25 or at
    the 3, and some two point tries as a run or a pass from the 3. No drive is under way there.
    """
    half = ["game_id", "half"]
    row = pl.int_range(pl.len()).over(half)
    kind = pl.col("type.text").fill_null("")
    flag = kind.str.contains("(?i)penalty")
    score = pl.max_horizontal("home_add", "away_add").fill_null(0) >= 3
    d = d.with_columns(
        to_kick=pl.when(kind.str.contains("(?i)kickoff")).then(row).backward_fill().over(half) - row,
        # The first row from here on that is neither a flag nor a timeout.
        to_other=pl.when(~kind.str.contains("(?i)penalty|timeout")).then(row).backward_fill().over(half) - row,
        # Read from the row before, so a scoring play is never taken for its own try.
        since_score=row - pl.when(score).then(row).forward_fill().shift(1).over(half),
        to_score=pl.when(score).then(row).backward_fill().over(half) - row,
    )
    after_score = (
        (pl.col("to_kick") > 0)
        & (pl.col("to_kick") + pl.col("since_score") <= LONGEST_TRY + 1)
        & (pl.col("to_score").is_null() | (pl.col("to_score") >= pl.col("to_kick")))
    ).fill_null(False)
    before_kick = (pl.col("to_kick") == pl.col("to_other")).fill_null(False)
    from_the_3 = (pl.col("start.yardsToEndzone") == 3).fill_null(False)
    return d.select((after_score & (flag | from_the_3)) | (before_kick & flag)).to_series()


def read_season(path: Path) -> pl.DataFrame:
    """One season's regulation rows with the points each side added on the row and the half's validity."""
    raw = pl.read_parquet(path, columns=COLUMNS, use_pyarrow=True)
    half = ["game_id", "half"]
    d = (
        raw.filter(pl.col("period") <= 4)
        .with_columns(half=((pl.col("period") + 1) // 2).cast(pl.Int64))
        .sort("game_id", "game_play_number")
        .with_columns(
            home_add=pl.col("homeScore") - pl.col("homeScore").shift(1).over("game_id").fill_null(0),
            away_add=pl.col("awayScore") - pl.col("awayScore").shift(1).over("game_id").fill_null(0),
        )
    )
    try_row = pl.col("type.text").fill_null("").str.contains(r"(?i)two point|2pt|extra point")
    d = d.with_columns(
        home_add=pl.when(try_row).then(0).otherwise("home_add"),
        away_add=pl.when(try_row).then(0).otherwise("away_add"),
    )
    one_score = [0, 2, 3, 6, 7, 8]
    fine = (
        pl.col("home_add").is_in(one_score)
        & pl.col("away_add").is_in(one_score)
        & ((pl.col("home_add") == 0) | (pl.col("away_add") == 0))
    )
    return d.with_columns(half_ok=fine.fill_null(False).all().over(half))


def plays_and_moves(d: pl.DataFrame) -> dict[str, np.ndarray]:
    """Every counted play with its state, the play that follows it, or the outcome that ends its half.

    Returns arrays of one entry per play: ``state``, ``next_state`` (-1 when the chain ends on this play),
    ``flip`` (the next play is the other team's), ``end_class`` (-1 when it does not end), ``label`` (the class of the
    next score in the half, seen by the team with the ball) and ``row`` (the play's row in ``d``).
    """
    known = (
        d["start.down"].is_in([1, 2, 3, 4])
        & (d["start.distance"] >= 1)
        & d["start.yardsToEndzone"].is_between(1, 99)
        & ~d["type.text"].fill_null("").str.contains(NOT_A_STATE)
        & d["start.pos_team.id"].is_not_null()
        & d["half_ok"]
        & ~not_a_down(d)
    ).fill_null(False)
    is_play = known.to_numpy()
    n = d.height
    half = (d["game_id"].rank("dense").to_numpy().astype(np.int64) * 2 + d["half"].to_numpy()).astype(np.int64)
    home_add, away_add = d["home_add"].fill_null(0).to_numpy(), d["away_add"].fill_null(0).to_numpy()
    home_scored = home_add > 0
    scored = home_scored | (away_add > 0)
    kind = np.where(home_scored, score_class(home_add), score_class(away_add))

    # Walk back through the rows: the next play and the next score of the same half, from each row on.
    order = np.arange(n)
    far = n + 1
    next_play = np.full(n + 1, far)
    next_score = np.full(n + 1, far)
    for i in range(n - 1, -1, -1):
        same = i + 1 < n and half[i + 1] == half[i]
        next_play[i] = i if is_play[i] else (next_play[i + 1] if same else far)
        next_score[i] = i if scored[i] else (next_score[i + 1] if same else far)

    rows = order[is_play]
    last = rows + 1 >= n
    after = np.where(last, 0, rows + 1)
    same_half = ~last & (half[after] == half[rows])
    following = np.where(same_half, next_play[after], far)
    score_at = next_score[rows]
    home_ball = (d["start.pos_team.id"] == d["homeTeamId"]).to_numpy()

    def seen_by(play_rows: np.ndarray, score_rows: np.ndarray) -> np.ndarray:
        """The score's class as the team with the ball on ``play_rows`` sees it; no score is ``NO_SCORE``."""
        has = score_rows < far
        at = np.where(has, score_rows, 0)
        own = home_scored[at] == home_ball[play_rows]
        return np.where(has, np.where(own, kind[at], SWAP[kind[at]]), NO_SCORE)

    # A score at or after this play and before the next one ends the chain here, as does the end of the half.
    ends = (score_at < following) | (following >= far)
    state = np.full(n, -1)
    state[rows] = state_index(
        d["start.down"].to_numpy()[rows].astype(np.int64),
        d["start.distance"].to_numpy()[rows],
        d["start.yardsToEndzone"].to_numpy()[rows],
        d["start.TimeSecsRem"].to_numpy()[rows],
    )
    safe = np.where(ends, 0, following)
    label = seen_by(rows, score_at)
    return {
        "row": rows,
        "state": state[rows],
        "next_state": np.where(ends, -1, state[safe]),
        "flip": np.where(ends, False, home_ball[safe] != home_ball[rows]),
        "end_class": np.where(ends, label, -1),
        "label": label,
    }


def solve_chain(
    state: np.ndarray, next_state: np.ndarray, flip: np.ndarray, end_class: np.ndarray, weight: np.ndarray, n: int
) -> np.ndarray:
    """The seven chances of each of ``n`` states, by solving ``A = K A + F swap(A) + R``.

    Each class and its mirror are solved together: ``s = a + mirror(a)`` satisfies ``(I - K - F) s = R + mirror(R)`` and
    ``m = a - mirror(a)`` satisfies ``(I - K + F) m = R - mirror(R)``. States never seen get NaN.
    """
    total = np.bincount(state, weight, n)
    seen = total > 0
    scale = np.where(seen, 1.0 / np.where(seen, total, 1.0), 0.0)
    moves = end_class < 0
    kept, turned = moves & ~flip, moves & flip
    keep = np.bincount(state[kept] * n + next_state[kept], weight[kept], n * n).reshape(n, n) * scale[:, None]
    turn = np.bincount(state[turned] * n + next_state[turned], weight[turned], n * n).reshape(n, n) * scale[:, None]
    over = ~moves
    stop = np.bincount(state[over] * 7 + end_class[over], weight[over], n * 7).reshape(n, 7) * scale[:, None]
    eye = np.eye(n)
    both = np.linalg.solve(eye - keep - turn, stop + stop[:, SWAP])
    diff = np.linalg.solve(eye - keep + turn, stop - stop[:, SWAP])
    chances = (both + diff) / 2
    chances[~seen] = np.nan
    return chances


def model_chances(d: pl.DataFrame, rows: np.ndarray) -> np.ndarray:
    """The shipped model's seven chances for the given rows."""
    import xgboost as xgb

    from sportsdataverse.cfb.cfb_fourth_down import EP_FEATURES

    assert list(EP_FEATURES) == list(ep_final_names)
    p = d[rows.tolist()]
    x = p.select(
        pl.col("start.TimeSecsRem").alias("TimeSecsRem"),
        pl.col("start.yardsToEndzone").alias("yards_to_goal"),
        pl.col("start.distance").alias("distance"),
        *[(pl.col("start.down") == k).cast(pl.Float64).alias(f"down_{k}") for k in (1, 2, 3, 4)],
        "pos_score_diff_start",
    ).select(ep_final_names)
    booster = xgb.Booster()
    booster.load_model(str(Path("sportsdataverse/cfb/models/ep_model.ubj")))
    dm = xgb.DMatrix(x.to_numpy().astype(np.float64), feature_names=list(ep_final_names))
    return booster.predict(dm).astype(np.float64)


def state_means(state: np.ndarray, values: np.ndarray, weight: np.ndarray, n: int) -> np.ndarray:
    """Weighted mean of each column of ``values`` within each state (NaN when a state has no weight)."""
    total = np.bincount(state, weight, n)
    out = np.column_stack([np.bincount(state, weight * values[:, k], n) for k in range(values.shape[1])])
    with np.errstate(invalid="ignore", divide="ignore"):
        return out / total[:, None]


def with_points(chances: np.ndarray) -> np.ndarray:
    """The seven chances with expected points added as an eighth column."""
    return np.column_stack([chances, chances @ POINTS])


def compare(m: dict[str, np.ndarray], model: np.ndarray, reps: int, seed: int, n_states: int = N_STATES) -> dict:
    """The three estimates per state, their gaps, and the simultaneous ranges from resampling games."""
    state, n = m["state"], n_states
    plays = np.bincount(state, minlength=n)
    counted = plays >= MIN_PLAYS
    label = np.eye(7)[m["label"]]

    def estimates(weight: np.ndarray) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
        chain = solve_chain(state, m["next_state"], m["flip"], m["end_class"], weight, n)
        return (
            with_points(chain),
            with_points(state_means(state, model, weight, n)),
            with_points(state_means(state, label, weight, n)),
        )

    ones = np.ones(len(state))
    chain, fitted, seen = estimates(ones)
    rng = np.random.default_rng(seed)
    games = int(m["game"].max()) + 1
    gaps = {"chain": [], "seen": []}
    for _ in range(reps):
        w = np.bincount(rng.integers(0, games, games), minlength=games)[m["game"]].astype(float)
        c, f, s = estimates(w)
        gaps["chain"].append((c - f)[counted])
        gaps["seen"].append((s - f)[counted])
    real = {}
    for name, value in (("chain", chain - fitted), ("seen", seen - fitted)):
        draws = np.stack(gaps[name])
        se = np.nanstd(draws, axis=0, ddof=1)
        point = value[counted]
        z = np.abs(draws - point) / np.where(se > 0, se, np.nan)
        # One critical value for the seven classes of every state, one for expected points of every state.
        crit_mix = np.quantile(np.nanmax(z[:, :, :7], axis=(1, 2)), 0.95)
        crit_ep = np.quantile(np.nanmax(z[:, :, 7], axis=1), 0.95)
        real[name] = {
            "ep": (np.abs(point[:, 7]) > EP_GAP) & (np.abs(point[:, 7]) > crit_ep * se[:, 7]),
            "mix": (np.abs(point[:, :7]) > CLASS_GAP) & (np.abs(point[:, :7]) > crit_mix * se[:, :7]),
            "se_ep": se[:, 7],
            "crit": [float(crit_ep), float(crit_mix)],
        }
    return {"plays": plays, "counted": counted, "chain": chain, "model": fitted, "seen": seen, "real": real}


def summarize(r: dict) -> dict:
    """The numbers the four rules read, from one comparison."""
    c, plays = r["counted"], r["plays"]
    share = plays[c] / plays.sum()
    every = plays / plays.sum()
    seen_any = plays > 0
    mean = {k: (every[seen_any, None] * r[k][seen_any]).sum(0) for k in ("chain", "model", "seen")}
    out = {
        "plays": int(plays.sum()),
        "states_counted": int(c.sum()),
        "share_of_plays_counted": float(share.sum()),
        "whole_mix": {k: dict(zip([*CLASS_NAMES, "ep"], v.round(5).tolist(), strict=True)) for k, v in mean.items()},
    }
    for name in ("chain", "seen"):
        real = r["real"][name]
        gap = (r[name] - r["model"])[c]
        any_mix = real["mix"].any(1)
        hidden = any_mix & (np.abs(gap[:, 7]) <= EP_GAP)
        out[f"{name}_vs_model"] = {
            "largest_whole_mix_gap": float(np.abs(mean[name] - mean["model"])[:7].max()),
            "whole_ep_gap": float(mean[name][7] - mean["model"][7]),
            "ep_share": float(share[real["ep"]].sum()),
            "ep_states": int(real["ep"].sum()),
            "mix_share": float(share[any_mix].sum()),
            "mix_states": int(any_mix.sum()),
            "mix_share_by_class": dict(zip(CLASS_NAMES, (share[:, None] * real["mix"]).sum(0).tolist(), strict=True)),
            "right_ep_wrong_mix_share": float(share[hidden].sum()),
            "mean_abs_ep_gap": float((share * np.abs(gap[:, 7])).sum() / share.sum()),
            "critical_values": real["crit"],
        }
    return out


def state_table(r: dict) -> pl.DataFrame:
    """One row per counted state: what the three estimates say and which gaps are real."""
    index = np.flatnonzero(r["counted"])
    rest, t = np.divmod(index, N_TIME)
    rest, y = np.divmod(rest, N_YARD)
    down, dist = np.divmod(rest, N_DIST)
    yards = ["1-4", "5-10", *[f"{a}-{a + 9}" for a in range(11, 91, 10)], "91-99"]
    cols: dict[str, object] = {
        "down": down + 1,
        "distance": [["1-3", "4-6", "7-9", "10", "11+"][k] for k in dist],
        "yards_to_goal": [yards[k] for k in y],
        "time_left": [["under 2", "2 to 5", "5 to 15", "over 15"][k] for k in t],
        "plays": r["plays"][index],
    }
    for k, name in enumerate([*CLASS_NAMES, "ep"]):
        for who in ("chain", "model", "seen"):
            cols[f"{name}_{who}"] = r[who][index, k].round(4)
    for who in ("chain", "seen"):
        cols[f"{who}_ep_gap_real"] = r["real"][who]["ep"]
        cols[f"{who}_mix_gap_real"] = r["real"][who]["mix"].any(1)
    return pl.DataFrame(cols)


def load(pbp_dir: Path, seasons: list[int]) -> tuple[dict[str, np.ndarray], np.ndarray, dict]:
    """Every counted play of the seasons, the shipped model's chances for it, and the row counts."""
    parts, chances, counts, games = [], [], {}, 0
    for season in seasons:
        d = read_season(pbp_dir / f"play_by_play_{season}.parquet")
        m = plays_and_moves(d)
        game = d["game_id"].rank("dense").to_numpy().astype(np.int64)[m["row"]] - 1 + games
        p = model_chances(d, m["row"])
        published = d["EP_start"].to_numpy()[m["row"]]
        halves = d.unique(["game_id", "half"])
        counts[season] = {
            "games": d["game_id"].n_unique(),
            "halves_left_out": int((~halves["half_ok"]).sum()),
            "plays": len(m["row"]),
            "largest_gap_to_published_ep": float(np.nanmax(np.abs(p @ POINTS - published))),
        }
        games += d["game_id"].n_unique()
        parts.append({**{k: v for k, v in m.items() if k != "row"}, "game": game, "season": np.full(len(game), season)})
        chances.append(p)
    merged = {k: np.concatenate([q[k] for q in parts]) for k in parts[0]}
    return merged, np.concatenate(chances), counts


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--pbp-dir", type=Path, required=True)
    ap.add_argument("--out", type=Path, default=HERE)
    ap.add_argument("--reps", type=int, default=REPS)
    args = ap.parse_args()
    m, model, counts = load(args.pbp_dir, list(SEASONS))

    def run(pick: np.ndarray, plays: dict[str, np.ndarray] = m, n_states: int = N_STATES) -> dict:
        part = {k: v[pick] for k, v in plays.items()}
        return compare(part, model[pick], args.reps, SEED, n_states)

    everything = np.ones(len(m["state"]), dtype=bool)
    main_run = run(everything)
    result = {"seasons": counts, "all": summarize(main_run), "season_groups": {}, "time_left": {}}
    for low, high in ((2014, 2017), (2018, 2021), (2022, 2025)):
        result["season_groups"][f"{low}-{high}"] = summarize(run((m["season"] >= low) & (m["season"] <= high)))
    table = state_table(main_run)
    for (name,), g in table.group_by("time_left", maintain_order=True):
        w = g["plays"] / g["plays"].sum()
        result["time_left"][str(name)] = {
            "plays": int(g["plays"].sum()),
            **{f"ep_{who}": float((w * g[f"ep_{who}"]).sum()) for who in ("chain", "model", "seen")},
            **{f"no_score_{who}": float((w * g[f"no_score_{who}"]).sum()) for who in ("chain", "model", "seen")},
            "chain_ep_gap_share": float((w * g["chain_ep_gap_real"]).sum()),
            "chain_mix_gap_share": float((w * g["chain_mix_gap_real"]).sum()),
            "seen_ep_gap_share": float((w * g["seen_ep_gap_real"]).sum()),
            "seen_mix_gap_share": float((w * g["seen_mix_gap_real"]).sum()),
        }
    timeless = {
        **m,
        "state": m["state"] // N_TIME,
        "next_state": np.where(m["end_class"] < 0, m["next_state"] // N_TIME, -1),
    }
    result["without_time"] = summarize(run(everything, timeless, N_STATES // N_TIME))
    args.out.mkdir(parents=True, exist_ok=True)
    (args.out / "result.json").write_text(json.dumps(result, indent=1) + "\n", encoding="utf-8", newline="\n")
    table.write_csv(args.out / "states.csv")


if __name__ == "__main__":
    main()
