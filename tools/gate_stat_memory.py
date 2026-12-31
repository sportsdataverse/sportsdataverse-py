"""Test the per-stat memory inside the daily NBA or WNBA rating: today's version against the per-stat one.

Both versions run the same filter (:mod:`sportsdataverse.nba.nba_current_impact`) on the same possessions. They
differ in the prior each player is pulled toward:

* ``published`` -- today's rating: a 365-day window of box lines, the box-prior models it ships with
  (``--published``, hoopR-nba-stats-data ``models/box_prior_v2.json``) and its shock SDs;
* ``stat`` -- :data:`~sportsdataverse.nba.nba_stat_memory.NBA_STAT_MEMORY` lines, box-prior models learned on
  those lines, and :data:`~sportsdataverse.nba.nba_stat_memory.NBA_STAT_MEMORY_PARAMS`.

Stages (``OUT`` keeps their files; a season already on disk is skipped):

* ``models`` -- one walk-forward box-prior model per season 2006-2027, learned from the seasons before it (career
  RAPM target, as ``tools/fit_box_prior_v2.py``) on the per-stat line at each training season's end. ``--d38``
  is the ``panel`` output of that tool. Writes ``box_prior_models.json``.
* ``priors`` -- each season's possessions and both priors at every weekly date. Ages, heights and positions come
  from that season's own files, as the published pipeline reads them.
* ``gate`` -- every weekly date of ``--seasons`` scored on the next 28 days of possessions of the season. Writes
  ``gate_<first>_<last>.json`` and its scores (``.parquet``: squared error per version, date and group).

The rules, fixed before any scoring: the per-stat version's pooled error is lower; the 2.5% quantile of that gain
is above zero when whole seasons are resampled 10,000 times; and the gain's 95% range is not wholly below zero in
the first four weeks of a season, on possessions with a player who changed teams, or on possessions with a rookie.

Everything was chosen on 2007-2013. **2014-2026 was scored once, on 2026-12-22, and is used up**: ``gate`` refuses
to read it. A changed version needs new games. The seasons left are 2026-27 on, and one season cannot be
resampled, so ``--since`` scores it on the pooled gain alone (the rule is in
``tests/fixtures/nba_stat_memory/README.md``).

``--league wnba`` builds and compares the same two versions of ``wnba_current_impact`` (its published models are
wehoop-wnba-stats-data's ``models/box_prior_v2.json``). Its 2014-2026 was scored once on the same rules, on
2026-12-26, and **did not pass**: the gain's range reaches below zero. Those seasons are used up there too,
and ``gate`` refuses later ones until a rule for them is written.

``--version combine`` (NBA) tests the per-stat rating with
:func:`~sportsdataverse.nba.nba_stat_combine.combined_stat_line` lines in place of the plain filter's. ``models``
first fits one walk-forward combiner a season from 2003 (``combiners/``, pickles this tool wrote itself), then the
box-prior models on the combined lines (``box_prior_models_combine.json``); ``priors`` adds its priors beside the
other two versions', which must exist; ``gate`` scores all three and compares it with each (``gate_combine_*``).
2026-27 is read from 2027-01-01 on, once, after the season: the rule is in the same README. The combiners take each
season's own ages and heights, never a later file's.

What was built together is scored together. Every version's priors read one copy of the raw files (``inputs/``). The
combiners and each version's priors record the files they came from (``combiners/inputs.json``,
``<version>/built_from.json``), and a stage or ``gate`` that finds one changed stops: start a new ``OUT``. ``gate`` also
stops unless every version holds the same possessions. It scores the seasons from 2026-27 on one at a time and once,
and only when all 1,230 games are in the box logs, the per-game stats and the possessions.

Usage::

    uv run --frozen python tools/gate_stat_memory.py models OUT --d38 DIR --poss-dir DIR --raw DIR
    uv run --frozen python tools/gate_stat_memory.py priors OUT --published box_prior_v2.json --poss-dir DIR --raw DIR
    uv run --frozen python tools/gate_stat_memory.py gate OUT --raw DIR
    uv run --frozen python tools/gate_stat_memory.py gate OUT --raw DIR --seasons 2027 2027 --since 2026-12-22
    uv run --frozen python tools/gate_stat_memory.py models OUT --league wnba --last 2013 --d38 DIR
    uv run --frozen python tools/gate_stat_memory.py models OUT --version combine --d38 DIR --poss-dir DIR --raw DIR
    uv run --frozen python tools/gate_stat_memory.py gate OUT --version combine --seasons 2027 2027 --since 2027-01-01
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import importlib.util
import json
import multiprocessing as mp
import pickle
import shutil
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from pathlib import Path

import numpy as np
import polars as pl

from sportsdataverse.nba.nba_box_prior import (
    BoxPriorModel,
    box_prior_features,
    career_rapm_target,
    train_box_prior,
)
from sportsdataverse.nba.nba_current_impact import CurrentImpactParams, current_impact_prior, run_current_impact
from sportsdataverse.nba.nba_possessions import nba_raw_store_season_frame
from sportsdataverse.nba.nba_rapm import RAPM_PENALTY
from sportsdataverse.nba.nba_stat_combine import (
    FIRST_SEASON,
    MIN_SEASONS,
    CombineInputs,
    StatCombiner,
    combined_stat_line,
    fit_stat_combiner,
)
from sportsdataverse.nba.nba_stat_memory import (
    NBA_STAT_MEMORY,
    NBA_STAT_MEMORY_PARAMS,
    STAT_EXPOSURE,
    GameSequence,
    player_stat_games,
    stat_line,
    stat_state,
)
from sportsdataverse.wnba.wnba_current_impact import (
    WNBA_CURRENT_IMPACT_PARAMS,
    WNBA_STAT_MEMORY,
    WNBA_STAT_MEMORY_PARAMS,
)

_spec = importlib.util.spec_from_file_location("fit_current_impact", Path(__file__).with_name("fit_current_impact.py"))
_ci = importlib.util.module_from_spec(_spec)  # type: ignore[arg-type]
_spec.loader.exec_module(_ci)  # type: ignore[union-attr]
_d38 = _ci._d38

FIRST, START, LAST = 1997, 2006, 2027  # first box season; first filtered season; last season with a model
TUNE = (2007, 2013)
SPENT = range(2014, 2027)  # scored once, never again
SCORED = {"nba": "2026-12-22", "wnba": "2026-12-26"}
FORWARD = dt.date(2026, 12, 22)  # the forward check of 2026-27 reads dates from the day the version was frozen
FORWARD_COMBINE = dt.date(2027, 1, 1)  # the same for the combining step, written down on 2026-12-31
EARLY_DAYS, BOOT = 28, 10_000
SEASON_GAMES = 1230  # 30 teams, 82 games each
MEMORY = {"nba": NBA_STAT_MEMORY, "wnba": WNBA_STAT_MEMORY}
PARAMS = {
    "nba": {"published": CurrentImpactParams(), "stat": NBA_STAT_MEMORY_PARAMS, "combine": NBA_STAT_MEMORY_PARAMS},
    "wnba": {"published": WNBA_CURRENT_IMPACT_PARAMS, "stat": WNBA_STAT_MEMORY_PARAMS},
}
MODEL_FILES = {"stat": "box_prior_models.json", "combine": "box_prior_models_combine.json"}
GROUPS = ("all", "early", "moved", "rookie")


def _use(league: str) -> None:
    """Point the input readers at a league; every worker process calls it too."""
    setattr(_d38, "LG", _d38.LEAGUES[league])


def dump_models(models: dict[int, BoxPriorModel]) -> str:
    """The models as JSON, in the layout of the published ``box_prior_v2.json``."""
    keys = ("o_coef", "o_intercept", "d_coef", "d_intercept")
    rows = [
        {
            "season": m.season,
            "train_seasons": m.train_seasons,
            "feature_names": m.feature_names,
            **{k: np.asarray(getattr(m, k)).tolist() for k in keys},
        }
        for m in models.values()
    ]
    return json.dumps({"models": rows})


def load_models(path: Path) -> dict[int, BoxPriorModel]:
    """``{season: model}``; a model from 2006 on that learned from its own season or a later one raises."""
    out = {}
    for r in json.loads(path.read_text(encoding="utf-8"))["models"]:
        s = int(r["season"])
        if s >= START and max(r["train_seasons"]) >= s:
            raise ValueError(f"the {s} box prior learned from season {max(r['train_seasons'])}")
        arrays = {k: np.asarray(r[k]) for k in ("o_coef", "o_intercept", "d_coef", "d_intercept")}
        out[s] = BoxPriorModel(
            feature_names=r["feature_names"], season=s, train_seasons=[int(t) for t in r["train_seasons"]], **arrays
        )
    return out


def bind(stamp: Path, files: list[Path]) -> None:
    """Record what an output was built from, or stop when it was built from something else."""
    now = {str(f.relative_to(stamp.parents[1])): hashlib.sha256(f.read_bytes()).hexdigest() for f in files}
    if stamp.exists():
        was = json.loads(stamp.read_text(encoding="utf-8"))
        if changed := sorted(k for k in was.keys() | now.keys() if was.get(k) != now.get(k)):
            raise SystemExit(f"{stamp.parent} was built from other files ({', '.join(changed[:3])}): start a new OUT")
    elif any(stamp.parent.glob("*[0-9].p*")):
        raise SystemExit(f"{stamp.parent} does not say what it was built from: start a new OUT")
    else:
        stamp.parent.mkdir(exist_ok=True)
        stamp.write_text(json.dumps(now, indent=1) + "\n", encoding="utf-8", newline="\n")


def recheck(stamp: Path) -> list[str]:
    """The files an output was built from, or stop when one of them is no longer the same."""
    if not stamp.exists():
        raise SystemExit(f"{stamp.parent} does not say what it was built from: start a new OUT")
    names = list(json.loads(stamp.read_text(encoding="utf-8")))
    bind(stamp, [stamp.parents[1] / f for f in names])
    return names


def _inputs(out: Path, last: int, poss_dir: str | None, raw: str) -> list[Path]:
    """One copy of the raw files every version's priors read, made once."""
    (out / "inputs").mkdir(exist_ok=True)

    def copy(season: int) -> list[Path]:
        # the season before the first one scored is read for its games only
        kinds = ("logs", "teams", "poss", "bio") if season >= START else ("logs", "teams", "poss")
        files = {k: out / "inputs" / f"{k}_{season}.parquet" for k in kinds}
        if not all(f.exists() for f in files.values()):
            logs, teams = _d38._logs(season, raw)
            frames = {"logs": logs, "teams": teams, "poss": _d38._poss(season, poss_dir)}
            if "bio" in files:
                frames["bio"] = _bio(season, raw)
            for k, frame in frames.items():
                frame.write_parquet(files[k])
        return list(files.values())

    with ThreadPoolExecutor(4) as ex:
        return [f for files in ex.map(copy, range(START - 1, last + 1)) for f in files]


def _sources(out: Path, version: str, last: int, inputs: list[Path]) -> list[Path]:
    """The files in ``out`` a version's priors come from."""
    own = [out / f"games_{last}.parquet", out / MODEL_FILES[version], *inputs]
    if version != "combine":
        return own
    fitted = [out / "combiners" / f"{s}.pkl" for s in range(FIRST_SEASON + MIN_SEASONS, last + 1)]
    return [*own, out / "combine_bio.parquet", *fitted]


def _games(out: Path, last: int, poss_dir: str | None, raw: str) -> pl.DataFrame:
    f = out / f"games_{last}.parquet"
    if not f.exists():
        rows = []
        for s in range(FIRST, last + 1):
            poss = _d38._poss(s, poss_dir).with_columns(pl.lit(s, pl.Int64).alias("season"))
            rows.append(player_stat_games(_d38._logs(s, raw)[0], poss))
        pl.concat(rows).sort("player_id", "game_date", "game_id").write_parquet(f)
    return pl.read_parquet(f)


class Lines:
    """The per-stat line of any date, with every stat's filter run once."""

    def __init__(self, games: pl.DataFrame) -> None:
        self.games, self.seq, self.memory = games, GameSequence(games), MEMORY[_d38.LG.name]
        self.states = {
            s: stat_state(self.seq, games[f"{s}_x"].to_numpy(), games[f"{s}_n"].to_numpy(), self.memory[s])
            for s in STAT_EXPOSURE
        }

    def __call__(self, as_of: dt.date, season: int) -> pl.DataFrame:
        return stat_line(self.games, self.memory, as_of, season, seq=self.seq, states=self.states)


class CombineLines:
    """The combined line of any date; each season's combiner learned from the seasons before it."""

    def __init__(self, out: Path, games: pl.DataFrame) -> None:
        self.out, self.inputs = out, CombineInputs(games, _bio_rows(out))
        self.fitted: dict[int, StatCombiner | None] = {}

    def __call__(self, as_of: dt.date, season: int) -> pl.DataFrame:
        if season not in self.fitted:
            early = season < FIRST_SEASON + MIN_SEASONS
            self.fitted[season] = None if early else load_combiner(self.out, season)
        return combined_stat_line(self.inputs, self.fitted[season], as_of, season)


def load_combiner(out: Path, season: int) -> StatCombiner:
    """A season's combiner from ``out``; one that learned from its own season or a later one raises."""
    fitted = pickle.loads((out / "combiners" / f"{season}.pkl").read_bytes())
    if fitted.season != season or max(fitted.trained_on) >= season:
        raise ValueError(f"combiners/{season}.pkl is season {fitted.season}'s, learned from {fitted.trained_on}")
    return fitted


def _fit_combiner(job: tuple[Path, int, int]) -> int:
    out, games_last, season = job
    inputs = CombineInputs(pl.read_parquet(out / f"games_{games_last}.parquet"), _bio_rows(out))
    fitted = fit_stat_combiner(inputs, season)
    (out / "combiners" / f"{season}.pkl").write_bytes(pickle.dumps(fitted))
    return season


def _bio_rows(out: Path) -> pl.DataFrame:
    return pl.read_parquet(out / "combine_bio.parquet")


def season_people(season: int, raw: str) -> pl.DataFrame:
    """The age and height the league listed for each player of a season, in that season's own file."""
    f = nba_raw_store_season_frame("leaguedashplayerbiostats", season, "regular-season_totals", raw_store_dir=raw)
    if f is None:
        raise SystemExit(f"{season} leaguedashplayerbiostats is not in the raw store {raw}")
    return f.select(
        pl.col("player_id").cast(pl.Int64),
        pl.lit(season, pl.Int64).alias("season"),
        pl.col("age").cast(pl.Float64),
        pl.col("player_height_inches").cast(pl.Float64, strict=False).alias("height_in"),
    ).unique("player_id", keep="first", maintain_order=True)


def combiners(out: Path, poss_dir: str | None, raw: str, last: int, workers: int) -> None:
    """One combiner per season from the first that has three seasons to learn from; one on disk is skipped."""
    _games(out, last - 1, poss_dir, raw)
    if not (out / "combine_bio.parquet").exists():
        pl.concat([season_people(s, raw) for s in range(FIRST, last + 1)]).write_parquet(out / "combine_bio.parquet")
    bind(out / "combiners" / "inputs.json", [out / f"games_{last - 1}.parquet", out / "combine_bio.parquet"])
    todo = [s for s in range(FIRST_SEASON + MIN_SEASONS, last + 1) if not (out / "combiners" / f"{s}.pkl").exists()]
    with ProcessPoolExecutor(workers, mp_context=mp.get_context("spawn")) as ex:
        # the latest seasons have the most rows to learn from, so they go first
        for s in ex.map(_fit_combiner, [(out, last - 1, s) for s in reversed(todo)]):
            print(f"combiner {s}", flush=True)


def models(out: Path, d38: Path, poss_dir: str | None, raw: str, last: int, version: str = "stat") -> None:
    games = _games(out, last - 1, poss_dir, raw)
    line = CombineLines(out, games) if version == "combine" else Lines(games)
    ages, static = pl.read_parquet(d38 / "ages.parquet"), pl.read_parquet(d38 / "static.parquet")
    feats = {}
    for s in range(FIRST, last):
        lp, lt = _d38._logs(s, raw)
        end = dt.date.fromisoformat(lp["game_date"].max()[:10]) + dt.timedelta(days=1)
        bio = ages.filter(pl.col("season") == s).join(static, on="player_id", how="left")
        f = box_prior_features(lp, lt, _d38._poss(s, poss_dir), bio, pad_poss=_d38.LG.pad_poss, line=line(end, s))
        feats[s] = f.with_columns(pl.lit(s, pl.Int64).alias("season"))
    grams = {s: _d38._gram(d38, s) for s in range(FIRST, last)}
    fitted = {}
    for s in range(START, last + 1):
        train = list(range(FIRST, s))
        target = career_rapm_target(
            {t: grams[t] for t in train}, ages, seasons=train, center=s, penalty=RAPM_PENALTY[_d38.LG.league_id]
        )
        x = pl.concat([feats[t] for t in train]).join(
            target.select("player_id", "season", "o_target", "d_target"), on=["player_id", "season"], how="inner"
        )
        fitted[s] = train_box_prior(x, season=s)
        print(f"model {s}: trained on {train[0]}-{train[-1]}", flush=True)
    (out / MODEL_FILES[version]).write_text(dump_models(fitted) + "\n", encoding="utf-8", newline="\n")


def _bio(season: int, raw: str) -> pl.DataFrame:
    """Age, height and listed position from the season's own files; every player either file names."""
    age = nba_raw_store_season_frame(
        "leaguedashplayerbiostats", season, "regular-season_totals", raw_store_dir=raw
    ).select(pl.col("player_id").cast(pl.Int64), pl.col("age").cast(pl.Float64))
    idx = nba_raw_store_season_frame("playerindex", season, None, raw_store_dir=raw).select(
        pl.col("person_id").cast(pl.Int64).alias("player_id"),
        pl.col("height").map_elements(_d38._height, return_dtype=pl.Float64).alias("height_in"),
        pl.col("position").map_elements(_d38._position_to_num, return_dtype=pl.Float64).alias("position_num"),
    )
    return idx.unique("player_id").join(age.unique("player_id"), on="player_id", how="full", coalesce=True)


def _season_priors(job: tuple) -> int:
    league, s, out, last, published, version = job
    _use(league)
    games = pl.read_parquet(out / f"games_{last}.parquet")
    line = CombineLines(out, games) if version == "combine" else Lines(games)
    use = {version: load_models(out / MODEL_FILES[version])[s]}
    if version == "stat":
        use = {"published": load_models(published)[s]} | use
    frames = []
    for t in (s - 1, s):
        lp, lt, held = (pl.read_parquet(out / "inputs" / f"{k}_{t}.parquet") for k in ("logs", "teams", "poss"))
        days = lp.select("game_id", pl.col("game_date").str.slice(0, 10).str.to_date()).unique("game_id")
        frames.append((lp, lt, held.join(days, on="game_id", how="inner")))
    poss = frames[1][2].with_columns(pl.lit(s, pl.Int64).alias("season")).select(_ci._KEEP)
    both = [pl.concat([a, b], how="diagonal_relaxed") for a, b in zip(*frames, strict=True)]
    bio = pl.read_parquet(out / "inputs" / f"bio_{s}.parquet")
    for v, model in use.items():
        rows = [
            current_impact_prior(
                *both, bio, model, d, pad_poss=_d38.LG.pad_poss, line=None if v == "published" else line(d, s)
            )
            for d in _ci.eval_dates(poss["game_date"])
        ]
        (out / v).mkdir(exist_ok=True)
        (out / v / "league.txt").write_bytes(league.encode())  # what fit_current_impact.py checks
        poss.write_parquet(out / v / f"poss_{s}.parquet")
        pl.concat(rows).with_columns(pl.lit("window").alias("kind")).write_parquet(out / v / f"priors_{s}.parquet")
    return s


def priors(
    out: Path, published: Path | None, poss_dir: str | None, raw: str, last: int, workers: int, version: str = "stat"
) -> None:
    _games(out, last, poss_dir, raw)
    if version == "combine":
        recheck(out / "combiners" / "inputs.json")
    inputs = _inputs(out, last, poss_dir, raw)
    files = {version: _sources(out, version, last, inputs)}
    if version == "stat":
        kept = out / "box_prior_published.json"
        if published.resolve() != kept.resolve():
            shutil.copyfile(published, kept)
        published = kept
        files["published"] = [out / f"games_{last}.parquet", kept, *inputs]
    for v, f in files.items():
        bind(out / v / "built_from.json", f)
    todo = [s for s in range(START, last + 1) if not (out / version / f"priors_{s}.parquet").exists()]
    with ProcessPoolExecutor(workers, mp_context=mp.get_context("spawn")) as ex:
        jobs = [(_d38.LG.name, s, out, last, published, version) for s in todo]
        for s in ex.map(_season_priors, jobs):
            print(f"priors {s}", flush=True)


class Moves:
    """Who is new to his team or to the league, from the regular-season box logs since 1996-97."""

    def __init__(self, logs: pl.DataFrame) -> None:
        logs = logs.sort("game_date", "game_id")
        by = logs.group_by("player_id", "season", maintain_order=True)
        teams = by.agg(pl.col("team_id").first().alias("first"), pl.col("team_id").last().alias("last"))
        self.teams = {(p, s): (a, b) for p, s, a, b in teams.iter_rows()}
        self.debut = dict(logs.group_by("player_id").agg(pl.col("season").min()).iter_rows())

    def moved(self, players: np.ndarray, team: np.ndarray, season: int) -> np.ndarray:
        """Per possession: a player whose team is not his first of the season or not his last of the season before."""
        ids, at = np.unique(players, return_inverse=True)
        at = at.reshape(players.shape)
        first = np.array([self.teams.get((p, season), (0, 0))[0] for p in ids.tolist()])[at]
        before = np.array([self.teams.get((p, season - 1), (0, 0))[1] for p in ids.tolist()])[at]
        t = team[:, None]
        return (((first > 0) & (t != first)) | ((before > 0) & (t != before))).any(1)

    def rookie(self, players: np.ndarray, season: int) -> np.ndarray:
        """Per possession: a player with no regular-season game before this season."""
        ids, at = np.unique(players, return_inverse=True)
        return np.array([self.debut.get(p, season) == season for p in ids.tolist()])[at.reshape(players.shape)].any(1)


def _score(job: tuple) -> pl.DataFrame:
    league, v, out, seasons, since, raw = job
    _use(league)
    data = _ci._Data(out / v, range(START, max(seasons) + 1))
    logs = [
        _d38._logs(s, raw)[0].select(
            pl.lit(s, pl.Int64).alias("season"),
            pl.col("player_id", "team_id").cast(pl.Int64),
            "game_id",
            pl.col("game_date").str.slice(0, 10),
        )
        for s in range(FIRST, max(seasons) + 1)
    ]
    moves = Moves(pl.concat(logs))
    dates = {s: [d for d in data.dates[s] if since is None or d >= since] for s in seasons}
    poss = pl.concat([data.poss[s] for s in data.seasons])
    snaps = run_current_impact(
        poss, data.window_priors(), [d for s in seasons for d in dates[s]], params=PARAMS[league][v]
    )
    rows = []
    for s in seasons:
        p = data.poss[s]
        off, de = p.select(_ci._OFF).to_numpy(), p.select(_ci._DEF).to_numpy()
        flag = {
            "moved": moves.moved(off, p["offense_team_id"].to_numpy(), s)
            | moves.moved(de, p["defense_team_id"].to_numpy(), s),
            "rookie": moves.rookie(off, s) | moves.rookie(de, s),
        }
        day, y = p["game_date"].to_numpy(), p["points"].to_numpy().astype(np.float64)
        for d in dates[s]:
            a = int(np.searchsorted(day, np.datetime64(d)))
            b = int(np.searchsorted(day, np.datetime64(d + dt.timedelta(days=_ci.HORIZON_DAYS))))
            masks = {"all": np.ones(b - a, bool), **{k: m[a:b] for k, m in flag.items()}}
            if (d - data.dates[s][0]).days < EARLY_DAYS:
                masks["early"] = masks["all"]
            r, ref = snaps[d][1], data.ref(d)
            for k, m in masks.items():
                sse, n = _ci.score(r, (off[a:b][m], de[a:b][m], y[a:b][m]), ref)
                rows.append((v, s, d, k, sse, n))
    return pl.DataFrame(rows, schema=["version", "season", "as_of", "group", "sse", "n"], orient="row")


def compare(scores: pl.DataFrame, group: str, old: str = "published", new: str = "stat") -> dict:
    """The ``new`` version's gain over the ``old`` one (basis points of squared error) in one group."""
    rows = scores.filter(pl.col("group") == group)
    # Equal season totals can conceal duplicated or missing weeks on either side.
    weeks = rows.group_by("season", "as_of").agg(
        pl.len().alias("rows"), pl.col("version").n_unique(), pl.col("n").n_unique()
    )
    if (
        set(rows["version"]) != {old, new}
        or rows.drop_nulls().height != rows.height
        or weeks.filter((pl.col("rows") != 2) | (pl.col("version") != 2) | (pl.col("n") != 1)).height
    ):
        raise ValueError("Expected one pair of equal weekly possession counts per scoring date")
    q = rows.group_by("season", "version").agg(pl.col("sse", "n").sum())
    q = q.pivot("version", index="season", values=["sse", "n"]).sort("season")
    was, now, n = (q[c].to_numpy() for c in (f"sse_{old}", f"sse_{new}", f"n_{new}"))
    if not np.array_equal(n, q[f"n_{old}"].to_numpy()):
        raise AssertionError("the two versions scored different possessions")
    gain = 1e4 * (was - now) / n
    ci = None
    if n.size > 1:
        i = np.random.default_rng(0).integers(0, n.size, (BOOT, n.size))
        boot = 1e4 * (was[i].sum(1) - now[i].sum(1)) / n[i].sum(1)
        ci = [float(x) for x in np.quantile(boot, [0.025, 0.975])]
    return {
        "gain_bp": float(1e4 * (was.sum() - now.sum()) / n.sum()),
        "ci95_bp": ci,
        "seasons_better": int((gain > 0).sum()),
        "seasons": int(n.size),
        "per_season_bp": {str(s): round(float(g), 3) for s, g in zip(q["season"], gain, strict=True)},
        "mse": {old: float(was.sum() / n.sum()), new: float(now.sum() / n.sum())},
        "n": int(n.sum()),
    }


def verdict(res: dict[str, dict]) -> dict[str, bool]:
    """The frozen rules, from :func:`compare` of every group (one season: the pooled gain only)."""
    out = {"main": res["all"]["gain_bp"] > 0}
    if res["all"]["ci95_bp"] is not None:
        out["certainty"] = res["all"]["ci95_bp"][0] > 0
        out |= {f"no_harm_{k}": res[k]["ci95_bp"][1] >= 0 for k in GROUPS[1:]}
    return out


def judge(scores: pl.DataFrame, old: str = "published", new: str = "stat") -> dict:
    """Every group's comparison of two versions, the frozen rules on them and whether all hold."""
    res = {k: compare(scores, k, old, new) for k in GROUPS if k in set(scores["group"])}
    rules = verdict(res)
    return {"groups": res, "rules": rules, "pass": all(rules.values())}


def check_corpus(out: Path, versions: list[str], seasons: range) -> None:
    """Stop unless every version's priors are of the build on disk and all read the same, complete possessions."""
    built = {v: recheck(out / v / "built_from.json") for v in versions}
    if "combine" in versions:
        recheck(out / "combiners" / "inputs.json")
    tables = {f for names in built.values() for f in names if f.startswith("games_")}
    if len(tables) != 1:
        raise SystemExit(
            f"the versions were built with different --last ({', '.join(sorted(tables))}): start a new OUT"
        )
    for s in range(START, max(seasons) + 1):
        first, *others = (pl.read_parquet(out / v / f"poss_{s}.parquet") for v in versions)
        if not all(first.equals(o) for o in others):
            raise SystemExit(f"the versions hold different {s} possessions: start a new OUT")
        if s in seasons and s > max(SPENT):
            stats = pl.read_parquet(out / min(tables))
            played = set(pl.read_parquet(out / "inputs" / f"logs_{s}.parquet")["game_id"])
            if len(played) != SEASON_GAMES:
                raise SystemExit(f"{s} has {len(played):,} of {SEASON_GAMES:,} games: score it after the last one")
            for what, held in (("possessions", first), ("per-game stats", stats.filter(pl.col("season") == s))):
                if gone := played - set(held["game_id"]):
                    raise SystemExit(f"{len(gone)} games of {s} have no {what}, such as {min(gone)}")


def gate(out: Path, raw: str, seasons: range, since: dt.date | None, version: str = "stat") -> dict:
    league = _d38.LG.name
    start = FORWARD_COMBINE if version == "combine" else FORWARD
    if set(seasons) & set(SPENT):
        raise SystemExit(f"2014-2026 was scored once on {SCORED[league]} and cannot be used again: score new games")
    if league == "wnba" and max(seasons) > max(SPENT):
        raise SystemExit("WNBA seasons from 2027 on have no scoring rule yet: write one before scoring them")
    if 2027 in seasons and (since is None or since < start):
        raise SystemExit(f"2026-27 is scored from {start} on: pass --since {start}")
    versions = ["published", "stat"] + (["combine"] if version == "combine" else [])
    f = out / f"gate_{'combine_' if version == 'combine' else ''}{seasons[0]}_{seasons[-1]}.json"
    if max(seasons) > max(SPENT):
        if len(seasons) > 1:
            raise SystemExit("seasons from 2026-27 on are scored one at a time")
        if f.exists():
            raise SystemExit(f"{f} holds the one score of {seasons[-1]}: keep it")
    check_corpus(out, versions, seasons)
    with ProcessPoolExecutor(len(versions), mp_context=mp.get_context("spawn")) as ex:
        scores = pl.concat(ex.map(_score, [(league, v, out, seasons, since, raw) for v in versions]))
    body: dict = {"seasons": [seasons[0], seasons[-1]], "since": since and str(since)}
    if version == "stat":
        body |= judge(scores)
        shown = {k: [r["gain_bp"], r["ci95_bp"]] for k, r in body["groups"].items()}
    else:
        against = {o: judge(scores.filter(pl.col("version").is_in([o, version])), o, version) for o in versions[:2]}
        body |= {"against": against, "pass": all(a["pass"] for a in against.values())}
        shown = {o: [a["groups"]["all"]["gain_bp"], a["groups"]["all"]["ci95_bp"]] for o, a in against.items()}
    scores.write_parquet(f.with_suffix(".parquet"))
    f.write_text(json.dumps(body, indent=1) + "\n", encoding="utf-8", newline="\n")
    print(json.dumps(shown | {"pass": body["pass"]}), flush=True)
    return body


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("stage", choices=["models", "priors", "gate"])
    ap.add_argument("out", type=Path)
    ap.add_argument("--d38", type=Path, help="fit_box_prior_v2.py panel output (models)")
    ap.add_argument("--published", type=Path, help="the published rating's box_prior_v2.json (priors)")
    ap.add_argument("--poss-dir")
    ap.add_argument("--league", choices=sorted(MEMORY), default="nba")
    ap.add_argument("--version", choices=sorted(MODEL_FILES), default="stat", help="the version under test")
    ap.add_argument("--raw", default=None, help="a -raw store checkout or http(s) base; default the league's on GitHub")
    ap.add_argument("--last", type=int, default=LAST, help="last season to build (models, priors)")
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--seasons", type=int, nargs=2, default=TUNE, metavar=("FIRST", "LAST"))
    ap.add_argument("--since", type=dt.date.fromisoformat, help="score only dates from this one on (gate)")
    a = ap.parse_args(argv)
    if a.version == "combine" and a.league != "nba":
        ap.error("the combining step is NBA only")
    held = _ci._dir_league(a.out)
    if held not in (None, a.league):
        raise SystemExit(f"{a.out} holds league {held}; use another directory for --league {a.league}")
    _use(a.league)
    a.raw = a.raw or _d38.LG.raw
    a.out.mkdir(parents=True, exist_ok=True)
    (a.out / "league.txt").write_bytes(a.league.encode())
    if a.stage == "models":
        if a.d38 is None:
            ap.error("models needs --d38")
        if a.version == "combine":
            combiners(a.out, a.poss_dir, a.raw, a.last, a.workers)
        models(a.out, a.d38, a.poss_dir, a.raw, a.last, a.version)
    elif a.stage == "priors":
        if a.published is None and a.version == "stat":
            ap.error("priors needs --published")
        priors(a.out, a.published, a.poss_dir, a.raw, a.last, a.workers, a.version)
    else:
        gate(a.out, a.raw, range(a.seasons[0], a.seasons[1] + 1), a.since, a.version)


if __name__ == "__main__":
    main()
