"""When a trailing college team should foul: a rule set on past seasons (rules: PLAN.md, result: RESULT.md).

Example:
    From the released files to the rule. ``prepare`` without a season reads every setting season; ``score`` needs the
    test seasons prepared one by one, and stops while the rule says foul nowhere::

        uv run python tools/models/college_late_fouling/study.py prepare --league mbb
        uv run python tools/models/college_late_fouling/study.py set --league mbb
        uv run python tools/models/college_late_fouling/study.py look --league mbb
"""

from __future__ import annotations

import argparse
import importlib
import json
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl
from scipy.special import expit

SEED = 20261226
DRAWS = 500
WINDOW = (15, 180)
BANDS = (15, 30, 60, 90, 120, 181)  # stretches of the clock described over the setting seasons
LEADS = (1, 12)
AT_ONCE = 8
#: Fouls already on the defense when the next one brings free throws, and the last regulation period.
BONUS = {"mbb": 6, "wbb": 4}
LAST_PERIOD = {"mbb": 2, "wbb": 4}
SET = {"mbb": range(2010, 2024), "wbb": range(2016, 2024)}
SCORE = {"mbb": range(2024, 2027), "wbb": range(2024, 2027)}
PENALTY = 1.0
#: Ridge penalty of the season margins: a game's spread over the spread of team strengths, about 11 squared over 8 squared.
STRENGTH_PENALTY = 2.0
MIN_ROWS = 200
#: Rows that say nothing about what the possession did.
QUIET = ("steal", "block", "timeout", "sub", "technical", "dead", "other")
FOUL_TERMS = 4


# --- plays to rows ---------------------------------------------------------------------------------------------------


def classify(plays: pl.DataFrame) -> pl.DataFrame:
    """Name each play by its text, which reads the same in every season (the type names do not).

    Args:
        plays: ESPN college plays with ``text`` and ``clock_display_value``.

    Returns:
        The plays with ``kind``, ``player`` (fouls and turnovers) and ``left`` (seconds on the clock).
    """
    text = pl.col("text").fill_null("")
    clock = pl.col("clock_display_value").str.split(":")
    kinds = [
        ("technical", text.str.contains("Technical Foul")),
        ("foul", text.str.starts_with("Foul on")),
        ("turnover", text.str.contains("Turnover")),
        ("free_made", text.str.contains("made Free Throw")),
        ("free_missed", text.str.contains("missed Free Throw")),
        ("dead", text.str.contains("Deadball")),
        ("defensive", text.str.contains("Defensive Rebound")),
        ("offensive", text.str.contains("Offensive Rebound")),
        ("steal", text.str.contains(r"Steal\.?$")),
        ("block", text.str.contains(r"Block\.?$")),
        ("timeout", text.str.contains("(?i)timeout")),
        ("made", text.str.contains(r" made ")),
        ("missed", text.str.contains(r" missed ")),
        ("sub", text.str.contains("subbing")),
        ("end", text.str.contains("(?i)^end ")),
    ]
    kind = pl.lit("other")
    for name, mask in reversed(kinds):
        kind = pl.when(mask).then(pl.lit(name)).otherwise(kind)
    return plays.with_columns(
        kind=kind,
        player=pl.coalesce(text.str.extract(r"^Foul on (.+?)\.?$", 1), text.str.extract(r"^(.*?)\s+Turnover", 1)),
        left=clock.list.get(0, null_on_oob=True).cast(pl.Float64, strict=False) * 60
        + clock.list.get(1, null_on_oob=True).cast(pl.Float64, strict=False),
    )


def possessions(plays: list[dict[str, Any]], fouls_needed: int) -> list[dict[str, Any]]:
    """Every time the leading team gains the ball late in one game with the defense in the bonus.

    Args:
        plays: One game's last regulation period, in order, as ``classify`` gives them, with ``home`` (the acting team
            is the home team), ``margin`` (home less away after the play) and ``fouls`` (personal fouls on the acting
            team so far this period).
        fouls_needed: Fouls already on the trailing team when the next one brings free throws.

    Returns:
        One row each: who leads, by how much, time left, how the ball was gained, what the defense did and what it cost.
    """
    loud = [p for p in plays if p["kind"] not in QUIET and (p["home"] is not None or p["kind"] == "end")]
    charged = {True: 0, False: 0}
    rows = []
    for i, play in enumerate(loud):
        if play["kind"] == "foul":
            charged[play["home"]] += 1
        kind, after = play["kind"], loud[i + 1 :]
        if kind not in ("made", "free_made", "turnover", "defensive") or play["left"] is None or play["margin"] is None:
            continue
        leader = play["home"] if kind == "defensive" else not play["home"]
        lead = play["margin"] if leader else -play["margin"]
        if not (LEADS[0] <= lead <= LEADS[1] and WINDOW[0] <= play["left"] <= WINDOW[1]):
            continue
        behind = charged[not leader]
        if kind == "turnover":  # an offensive foul can be written after the turnover it caused; it still counts
            own = _same_foul(play, after)
            after, behind = after[own:], behind + own
        elif kind == "made" and after and after[0]["kind"] == "foul" and after[0]["home"] is leader:
            if after[0]["left"] == play["left"]:
                continue  # a basket and a foul: the ball changes hands after the free throw
        elif kind == "free_made" and after and after[0]["kind"].startswith("free") and after[0]["home"] is not leader:
            continue
        if behind < fouls_needed or not after:
            continue
        rows.append(
            {
                "leader_home": leader,
                "margin": lead,
                "left": play["left"],
                "gained": {"turnover": "turnover", "defensive": "miss"}.get(kind, "score"),
                **_outcome(play, after, leader),
            }
        )
    return rows


def _same_foul(play: dict[str, Any], after: list[dict[str, Any]]) -> int:
    if not after or after[0]["kind"] != "foul" or after[0]["home"] is not play["home"]:
        return 0
    return int(after[0]["left"] == play["left"] and after[0]["player"] == play["player"])


def _outcome(play: dict[str, Any], after: list[dict[str, Any]], leader: bool) -> dict[str, Any]:
    first, gained = after[0], play["left"]
    fouled = first["kind"] == "foul" and first["home"] is not leader and gained - (first["left"] or 0) <= AT_ONCE
    points, over = 0, None
    margin = play["margin"] if leader else -play["margin"]
    for p in after:
        mine = p["home"] is leader
        if p["kind"] == "end" or (not mine and p["kind"] != "foul"):
            if over is None or p["kind"] == "defensive":
                over = p["left"] or 0
            break
        now = (p["margin"] if leader else -p["margin"]) if p["margin"] is not None else margin
        if mine:
            if p["kind"] in ("made", "free_made", "turnover"):
                over = p["left"] or 0
            points += max(now - margin, 0) if p["kind"] in ("made", "free_made") else 0
            margin = now
            if p["kind"] == "turnover":
                break
    used = max(gained - (over or 0), 0.0)
    return {"fouled": fouled, "points": points, "used": used, "going": used > AT_ONCE}


def strength(games: pl.DataFrame) -> pl.DataFrame:
    """What the season's other games say about each game: a ridge of margins with the game itself taken out.

    Args:
        games: ``game_id``, ``home_id``, ``away_id``, ``neutral`` and ``final`` (home less away).

    Returns:
        ``game_id`` and ``expected``, the home team's expected margin.
    """
    teams, codes = np.unique(np.concatenate([games["home_id"], games["away_id"]]), return_inverse=True)
    n = games.height
    x = np.zeros((n, len(teams) + 1))
    x[np.arange(n), codes[:n]] = 1.0
    x[np.arange(n), codes[n:]] = -1.0
    x[:, -1] = 1.0 - games["neutral"].cast(pl.Float64).to_numpy()
    y = games["final"].cast(pl.Float64).to_numpy()
    inner = np.linalg.inv(x.T @ x + np.diag([STRENGTH_PENALTY] * len(teams) + [1e-6]))
    fitted = x @ (inner @ (x.T @ y))
    held = np.einsum("ij,jk,ik->i", x, inner, x)
    return games.select("game_id", expected=pl.Series(y - (y - fitted) / (1 - held)))


def prepare(league: str, season: int) -> pl.DataFrame:
    """One season's rows, from the released plays and schedule."""
    package = importlib.import_module(f"sportsdataverse.{league}")
    plays = getattr(package, f"load_{league}_pbp")([season]).select(
        "game_id", "order_index", "period_number", "text", "clock_display_value", "team_id", "home_team_id", "home_score",
        "away_score",
    )  # fmt: skip
    games = (
        getattr(package, f"load_{league}_schedule")([season])
        .select(
            pl.col("game_id", "home_id", "away_id").cast(pl.Int64),
            neutral=pl.col("neutral_site").fill_null(False),
            home_final=pl.col("home_score").cast(pl.Int64, strict=False),
            away_final=pl.col("away_score").cast(pl.Int64, strict=False),
            done=pl.col("status_type_completed"),
        )
        .with_columns(final=pl.col("home_final") - pl.col("away_final"))
        .filter((pl.col("done") == True) & pl.col("final").is_not_null() & (pl.col("final") != 0))
        .unique("game_id")
    )
    plays = plays.with_columns(pl.col("game_id").cast(pl.Int64), margin=pl.col("home_score") - pl.col("away_score"))
    ends = plays.sort("game_id", "order_index").group_by("game_id").agg(pl.col("home_score", "away_score").last())
    kept = ends.join(games, on="game_id").filter(
        pl.col("home_score") == pl.col("home_final"), pl.col("away_score") == pl.col("away_final")
    )
    late = (
        classify(plays.filter(pl.col("period_number") == LAST_PERIOD[league]).join(kept, on="game_id", how="semi"))
        .with_columns(home=pl.col("team_id") == pl.col("home_team_id"))
        .sort("game_id", "order_index")
        .select("game_id", "kind", "player", "left", "home", "margin")
    )
    rows = []
    for (game,), part in late.group_by(["game_id"], maintain_order=True):
        rows += [{"game_id": game, **row} for row in possessions(part.to_dicts(), BONUS[league])]
    sign = pl.when(pl.col("leader_home")).then(-1).otherwise(1)
    return (
        pl.DataFrame(rows)
        .join(kept.select("game_id", "final"), on="game_id")
        .join(strength(games), on="game_id")
        .select(
            "game_id", "margin", "left", "gained", "fouled", "points", "used", "going",
            season=pl.lit(season), won=sign * pl.col("final") > 0, gap=sign * pl.col("expected"),
        )
    )  # fmt: skip


# --- the rule and its test -------------------------------------------------------------------------------------------


def base(rows: pl.DataFrame) -> np.ndarray:
    """Everything but the fouling: margin, time, their mixes, margin marks, how the ball was gained, strength gap."""
    m, t = rows["margin"].cast(pl.Float64).to_numpy(), rows["left"].to_numpy()
    gained = rows["gained"].to_numpy()
    marks = [(m >= low) & (m <= low + 2) for low in (1, 4, 7)]
    how = [gained == "turnover", gained == "miss"]
    return np.column_stack([m, t, m / np.sqrt(t), m * t, *marks, *how, rows["gap"].to_numpy()]).astype(float)


def foul_terms(rows: pl.DataFrame, fouled: np.ndarray) -> np.ndarray:
    """Fouling alone and with margin, root time and their product."""
    m, root = rows["margin"].cast(pl.Float64).to_numpy(), np.sqrt(rows["left"].to_numpy())
    return fouled.astype(float)[:, None] * np.column_stack([np.ones_like(m), m, root, m * root])


def fit(x: np.ndarray, y: np.ndarray, weight: np.ndarray | None = None) -> np.ndarray:
    """Logistic regression with an L2 penalty on standardized inputs; the coefficients come back on the raw scale."""
    w = np.ones(len(y)) if weight is None else weight
    mean = np.average(x, axis=0, weights=w)
    sd = np.sqrt(np.average((x - mean) ** 2, axis=0, weights=w))
    sd = np.where(sd > 0, sd, 1.0)
    z = np.column_stack([np.ones(len(y)), (x - mean) / sd])
    ridge = np.diag([0.0] + [PENALTY] * x.shape[1])
    beta = np.zeros(z.shape[1])
    for _ in range(50):
        p = expit(z @ beta)
        slope = z.T @ (w * (y - p)) - ridge @ beta
        step = np.linalg.solve((z * (w * p * (1 - p))[:, None]).T @ z + ridge, slope)
        beta = beta + step
        if np.abs(step).max() < 1e-8:
            break
    raw = beta[1:] / sd
    return np.concatenate([[beta[0] - raw @ mean], raw])


def chance(beta: np.ndarray, x: np.ndarray) -> np.ndarray:
    """Win chance of the trailing team."""
    return expit(beta[0] + x @ beta[1:])


def says_foul(beta: np.ndarray, rows: pl.DataFrame) -> np.ndarray:
    """Where the fitted effect of fouling is above zero."""
    return foul_terms(rows, np.ones(rows.height)) @ beta[-FOUL_TERMS:] > 0


def effects(rows: pl.DataFrame, side: np.ndarray, weight: np.ndarray | None = None) -> tuple[float, float]:
    """Average change in win chance from fouling, where the rule says foul and where it says defend."""
    x0, fouled = base(rows), rows["fouled"].to_numpy()
    y = rows["won"].cast(pl.Float64).to_numpy()
    w = np.ones(len(y)) if weight is None else weight
    beta = fit(np.column_stack([x0, fouled & side, fouled & ~side]), y, w)
    plain = np.column_stack([x0, np.zeros((len(y), 2))])
    pushed = np.column_stack([x0, side, ~side]).astype(float)
    gain = chance(beta, pushed) - chance(beta, plain)
    return tuple(float(np.average(gain[s], weights=w[s])) if w[s].sum() else 0.0 for s in (side, ~side))  # type: ignore[return-value]


def test(rows: pl.DataFrame, side: np.ndarray, draws: int = DRAWS) -> dict[str, Any]:
    """The two effects with 95% ranges over resampled games."""
    _, codes = np.unique(rows["game_id"].to_numpy(), return_inverse=True)
    games = int(codes.max()) + 1
    rng = np.random.default_rng(SEED)
    drawn = []
    for _ in range(draws):
        weight = np.bincount(rng.integers(0, games, games), minlength=games)[codes].astype(float)
        drawn.append(effects(rows, side, weight))
    low, high = np.quantile(np.array(drawn), [0.025, 0.975], axis=0)
    fouled, out = rows["fouled"].to_numpy(), {}
    for i, (name, mask) in enumerate((("foul", side), ("defend", ~side))):
        out[name] = {
            "effect": effects(rows, side)[i],
            "range": [float(low[i]), float(high[i])],
            "fouled": int((fouled & mask).sum()),
            "not_fouled": int((~fouled & mask).sum()),
        }
    return out


def judge(versions: dict[str, dict[str, Any]]) -> dict[str, bool]:
    """The pass rule of PLAN.md over both versions of the control."""
    enough = all(min(s["fouled"], s["not_fouled"]) >= MIN_ROWS for v in versions.values() for s in v.values())
    up = all(v["foul"]["range"][0] > 0 for v in versions.values())
    down = all(v["defend"]["range"][1] < 0 for v in versions.values())
    return {"enough_rows": enough, "foul_helps": up, "defend_better": down, "passes": enough and up and down}


def first_moments(beta: np.ndarray) -> dict[str, list[int]]:
    """For each margin, the span of seconds left (15 to 180) where the rule says foul, as a list of its edges."""
    out = {}
    for margin in range(LEADS[0], LEADS[1] + 1):
        times = np.arange(WINDOW[0], WINDOW[1] + 1)
        grid = pl.DataFrame({"margin": np.full(len(times), margin), "left": times.astype(float)})
        yes = times[says_foul(beta, grid)]
        out[str(margin)] = [int(yes.min()), int(yes.max())] if len(yes) else []
    return out


def describe(rows: pl.DataFrame, side: np.ndarray) -> list[dict[str, Any]]:
    """What each choice cost, and how often teams foul, on each side of the rule."""
    named = rows.with_columns(says=pl.Series(np.where(side, "foul", "defend")))
    costs = named.group_by("says", "fouled").agg(
        rows=pl.len(), points=pl.col("points").mean(), seconds=pl.col("used").mean(), won=pl.col("won").mean()
    )
    return costs.sort("says", "fouled").to_dicts()


def by_time(rows: pl.DataFrame) -> dict[str, dict[str, Any]]:
    """The effect of fouling at once in each stretch of the clock, over every margin."""
    out = {}
    for low, high in zip(BANDS, BANDS[1:]):
        part = rows.filter(pl.col("left").is_between(low, high, closed="left"))
        out[f"{low} to {high - 1}"] = test(part, np.ones(part.height, bool))["foul"]
    return out


def read(work: Path, league: str, seasons: range) -> pl.DataFrame:
    """Prepared rows of several seasons."""
    return pl.concat([pl.read_parquet(work / f"{league}_{s}.parquet") for s in seasons])


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("step", choices=("prepare", "set", "look", "score"))
    parser.add_argument("--league", choices=tuple(BONUS), required=True)
    parser.add_argument("--season", type=int)
    parser.add_argument("--work", type=Path, default=Path("/tmp/college_late_fouling"))
    parser.add_argument("--out", type=Path, default=Path(__file__).with_name("result.json"))
    args = parser.parse_args()
    if args.step == "prepare":
        args.work.mkdir(parents=True, exist_ok=True)
        for season in [args.season] if args.season else SET[args.league]:
            path = args.work / f"{args.league}_{season}.parquet"
            prepare(args.league, season).write_parquet(path)
            print(path, flush=True)
        return
    result = json.loads(args.out.read_text()) if args.out.exists() else {}
    if args.step != "look" and args.league in result.get("score", {}):
        raise SystemExit("already scored: the test seasons are read once. Pass a fresh --out to repeat the study")
    if args.step == "set":
        rows = read(args.work, args.league, SET[args.league])
        x = np.column_stack([base(rows), foul_terms(rows, rows["fouled"].to_numpy())])
        beta = fit(x, rows["won"].cast(pl.Float64).to_numpy())
        result.setdefault("rule", {})[args.league] = {
            "rows": rows.height, "fouled": int(rows["fouled"].sum()), "coefficients": beta.tolist(),
            "says_foul_seconds_left": first_moments(beta),
        }  # fmt: skip
        print(json.dumps(result["rule"][args.league], indent=1))
    elif args.step == "look":  # the setting seasons only: a description, not part of the rule
        rows = read(args.work, args.league, SET[args.league])
        going = rows.filter(pl.col("fouled") | pl.col("going"))
        result.setdefault("look", {})[args.league] = {
            "all": by_time(rows), "still_going": by_time(going),
            "choices": describe(rows, np.zeros(rows.height, bool)),
        }  # fmt: skip
        print(json.dumps(result["look"][args.league], indent=1))
    else:
        if not any(result["rule"][args.league]["says_foul_seconds_left"].values()):
            raise SystemExit("the rule says foul nowhere, so it can't pass: the test seasons stay unread")
        rows = read(args.work, args.league, SCORE[args.league])
        beta = np.array(result["rule"][args.league]["coefficients"])
        going = rows.filter(pl.col("fouled") | pl.col("going"))
        versions = {name: test(part, says_foul(beta, part)) for name, part in (("all", rows), ("still_going", going))}
        result.setdefault("score", {})[args.league] = {
            "versions": versions, "verdict": judge(versions), "choices": describe(rows, says_foul(beta, rows)),
        }  # fmt: skip
        print(json.dumps(result["score"][args.league], indent=1))
    args.out.write_text(json.dumps(result, indent=1) + "\n")


if __name__ == "__main__":
    main()
