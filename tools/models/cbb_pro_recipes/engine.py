"""Arrays, sparse ridge solves and scores shared by every pro-recipe rating of one college league.

Everyone who ever appears gets one column for offense and one for defense, in every season, so seasons can be
stacked, a past rating can be a starting value, and a game can be scored with one sparse product. Ratings are points
per 100 possessions; positive defense means fewer points allowed.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

import numpy as np
import polars as pl
from scipy.sparse import csr_matrix, diags
from scipy.sparse.linalg import LinearOperator, cg

#: Penalty and carry of the team ratings: the blended rating's own frozen values, the same in both leagues.
TEAM_LAMBDA, TEAM_CARRY = 10000.0, 0.8
COUNTS = (
    "field_goals_made", "field_goals_attempted", "three_point_field_goals_made", "fga_three", "fga_rim", "fga_mid",
    "free_throws_attempted", "turnovers", "points", "offensive_rebounds", "defensive_rebounds", "assists", "blocks",
    "steals", "fouls", "o_poss", "minutes",
)  # fmt: skip
FACTORS = ("shooting", "free_throws", "turnovers", "rebounds")


@dataclass
class SeasonArrays:
    """One season. Rows of ``x`` are stint-offenses; ``n`` possessions, ``resp`` summed points by response name."""

    season: int
    x: csr_matrix
    n: np.ndarray
    side: np.ndarray
    day: np.ndarray
    game: np.ndarray
    floor: np.ndarray
    off: np.ndarray
    dfn: np.ndarray
    off_team: np.ndarray
    def_team: np.ndarray
    resp: dict[str, np.ndarray]
    shots: dict[str, np.ndarray]
    box: dict[str, np.ndarray]
    who: np.ndarray  #: people of this season
    team: np.ndarray  #: their team
    class_year: np.ndarray
    height: np.ndarray
    cut: int  #: February 1 as an ordinal day


@dataclass
class Later:
    """Games to score: predicted floor margins are ``f @ beta``."""

    f: csr_matrix
    margin: np.ndarray
    luck: np.ndarray
    n: np.ndarray
    game: np.ndarray
    n_games: int
    tail: int  #: level and home-court coefficients at the end of ``beta``


@dataclass
class Team:
    o: np.ndarray
    d: np.ndarray
    mu: float
    hca: float


@dataclass
class League:
    """All seasons of one league on one person index."""

    people: int
    teams: int
    seasons: dict[int, SeasonArrays]
    ids: list[str]
    size: int = 0
    #: By season: person, day and remembered stats, one row per player and game (only if ``remembered.parquet`` is there).
    memory: dict[int, tuple[np.ndarray, np.ndarray, np.ndarray]] | None = None
    cache: dict[tuple, object] = field(default_factory=dict)


def load(root: Path, seasons: list[int], february: tuple[int, int] = (2, 1)) -> League:
    """Read the frames written by ``prep`` and index every person and team over all ``seasons``."""
    people = {s: pl.read_parquet(root / f"people_{s}.parquet") for s in seasons}
    ids = sorted(set().union(*[p["person_id"].to_list() for p in people.values()]))
    team_names = sorted(set().union(*[p["team"].to_list() for p in people.values()]))
    pi, ti = {p: i for i, p in enumerate(ids)}, {t: i for i, t in enumerate(team_names)}
    codes = pl.DataFrame({"id": ids, "code": np.arange(len(ids), dtype=np.int32)})
    size = 2 * len(ids) + 2 * len(seasons)
    league = League(len(ids), len(team_names), {}, ids, size)

    def five(col: pl.Series) -> np.ndarray:
        long = col.explode(empty_as_null=False).alias("id").to_frame()
        got = long.join(codes, on="id", how="left", maintain_order="left")["code"]
        if got.null_count():
            raise ValueError("someone on the floor is missing from the season's people")
        result: np.ndarray = got.to_numpy().astype(np.int32).reshape(-1, 5)
        return result

    for j, s in enumerate(seasons):
        st, sh, bx = (pl.read_parquet(root / f"{k}_{s}.parquet") for k in ("stints", "shots", "box"))
        pp = people[s]
        off, dfn = five(st["off_ids"]), five(st["def_ids"])
        rows, side = st.height, np.where(st["is_home_offense"].to_numpy(), 1.0, -1.0)
        nuisance = np.full((rows, 1), 2 * len(ids) + 2 * j, dtype=np.int32)
        col = np.hstack([off, dfn + len(ids), nuisance, nuisance + 1]).ravel()
        val = (
            np.hstack([np.ones((rows, 5)), -np.ones((rows, 5)), np.ones((rows, 1)), side[:, None]])
            .ravel()
            .astype(np.float32)
        )
        x = csr_matrix((val, col, np.arange(0, 12 * rows + 1, 12)), shape=(rows, size))
        f = {c: st[c].to_numpy().astype(float) for c in ("n_poss", "pts", "fga", "fgm2", "fga3", "fgm3", "fta", "ftm", "tov", "oreb")}  # fmt: skip
        fg_points = 2 * f["fgm2"] + 3 * f["fgm3"]
        early = _days(st["game_date"]) <= date(s, *february).toordinal()  # so that a February rating knows no more
        chance = float(f["pts"][early].sum() / f["n_poss"][early].sum())  # a possession's average worth
        resp = {"pts": f["pts"], "fgm3": f["fgm3"], "fga3": f["fga3"], "ftm": f["ftm"], "fta": f["fta"]}
        resp["shooting"] = fg_points - chance * f["fga"]
        resp["free_throws"] = f["pts"] - fg_points - chance * 0.44 * f["fta"]
        resp["turnovers"] = -chance * f["tov"]
        resp["rebounds"] = f["pts"] - resp["shooting"] - resp["free_throws"] - resp["turnovers"] - chance * f["n_poss"]
        known = sh.filter(pl.col("shooter").is_not_null() & pl.col("shooter").is_in(ids))
        league.seasons[s] = SeasonArrays(
            s, x, f["n_poss"], side, _days(st["game_date"]), st["contest_id"].rank("dense").to_numpy().astype(int) - 1,
            st["floor"].rank("dense").to_numpy().astype(int) - 1, off, dfn,
            np.array([ti[t] for t in st["off_team"]]), np.array([ti[t] for t in st["def_team"]]), resp,
            {
                "stint": known["stint"].to_numpy().astype(int), "who": np.array([pi[p] for p in known["shooter"]]),
                "ft": known["ft"].to_numpy(), "att": known["att"].to_numpy().astype(float),
                "made": known["made"].to_numpy().astype(float),
            },
            {
                "who": np.array([pi[p] for p in bx["person_id"]]), "day": _days(bx["game_date"]),
                "game": bx["contest_id"].rank("dense").to_numpy().astype(int) - 1,
                **{c: bx[c].fill_null(0).to_numpy().astype(float) for c in COUNTS},
            },
            np.array([pi[p] for p in pp["person_id"]]), np.array([ti[t] for t in pp["team"]]),
            pp["class_year"].fill_null(float("nan")).to_numpy().astype(float),
            pp["height"].fill_null(float("nan")).to_numpy().astype(float),
            date(s, *february).toordinal(),
        )  # fmt: skip
    if (root / "remembered.parquet").exists():
        league.memory = _memory(root / "remembered.parquet", codes, seasons)
    return league


def _memory(
    path: Path, codes: pl.DataFrame, seasons: list[int]
) -> dict[int, tuple[np.ndarray, np.ndarray, np.ndarray]]:
    from tools.models.cbb_pro_recipes.box import REMEMBERED

    t = (
        pl.read_parquet(path, columns=["season", "person_id", "game_date", "games", *REMEMBERED])
        .join(codes, left_on="person_id", right_on="id", how="inner")
        .sort("season", "code", "game_date", "games")
    )
    out = {}
    for s in seasons:
        x = t.filter(pl.col("season") == s)
        out[s] = (
            x["code"].to_numpy().astype(int),
            _days(x["game_date"]),
            x.select(REMEMBERED).to_numpy().astype(float),
        )
    return out


def _days(s: pl.Series) -> np.ndarray:
    result: np.ndarray = (s.cast(pl.Date).cast(pl.Int32).to_numpy() + date(1970, 1, 1).toordinal()).astype(int)
    return result


# ------------------------------------------------------------------ luck


def shot_rates(lg: League, s: int, day: int, ft: bool, k: float) -> tuple[np.ndarray, np.ndarray, float]:
    """Makes and attempts per person in every game through ``day`` (earlier seasons too), and the league's rate.

    The league's rate is that of the latest season with an attempt by then: last season's, for a day before ``s`` began.
    """
    made, att, league = np.zeros(lg.people), np.zeros(lg.people), 0.0
    for q in [y for y in lg.seasons if y <= s]:
        a = lg.seasons[q]
        keep = (a.shots["ft"] == ft) & (a.day[a.shots["stint"]] <= day)
        made += np.bincount(a.shots["who"][keep], a.shots["made"][keep], lg.people)
        att += np.bincount(a.shots["who"][keep], a.shots["att"][keep], lg.people)
        if a.shots["att"][keep].sum() > 0:
            league = float(a.shots["made"][keep].sum() / a.shots["att"][keep].sum())
    return made, att, league


def luck(lg: League, s: int, day: int, *, ft: bool, k: float, seen: bool) -> np.ndarray:
    """Points per stint above what the shooters' own rates expect, rates known through ``day``.

    With ``seen`` the stint's own shots are left out of the shooter's rate, so a made shot doesn't raise its own
    expectation. Shots by unknown shooters count as expected (no luck).
    """
    a = lg.seasons[s]
    made, att, league = shot_rates(lg, s, day, ft, k)
    keep = a.shots["ft"] == ft
    w, st, n, m = (a.shots[c][keep] for c in ("who", "stint", "att", "made"))
    own = (a.day[st] <= day) if seen else np.zeros(len(st), bool)
    rate = (made[w] - own * m + k * league) / (att[w] - own * n + k)
    result: np.ndarray = (1.0 if ft else 3.0) * np.bincount(st, m - n * rate, len(a.n))
    return result


# --------------------------------------------------------------- solving


def normal(lg: League, s: int, day: int | None) -> csr_matrix:
    """``X' W X`` of season ``s`` through ``day`` (all of it for ``None``)."""
    key = ("normal", s, day)
    if key not in lg.cache:
        a = lg.seasons[s]
        w = a.n if day is None else a.n * (a.day <= day)
        lg.cache[key] = (a.x.T @ diags(w) @ a.x).tocsr()
    return lg.cache[key]


def moment(lg: League, s: int, day: int | None, points: np.ndarray) -> np.ndarray:
    a = lg.seasons[s]
    result: np.ndarray = a.x.T @ (100.0 * (points if day is None else points * (a.day <= day)))
    return result


def solve(g: csr_matrix, r: np.ndarray, lam: np.ndarray | float, start: np.ndarray, people: int) -> np.ndarray:
    """Ridge toward ``start``: minimizes ``b'Gb - 2r'b + sum(lam (b - start)^2)``; the level and home court are free."""
    pen = np.full(len(r), 1e-3)
    pen[: 2 * people] = lam
    diag = g.diagonal() + pen
    op = LinearOperator(g.shape, matvec=lambda v: g @ v + pen * v)
    change, flag = cg(op, r - g @ start, rtol=1e-5, maxiter=2000, M=diags(1.0 / diag))
    if flag:
        raise RuntimeError(f"the solver stopped early ({flag})")
    result: np.ndarray = start + change
    return result


def team_ratings(lg: League, s: int, day: int | None, last: Team | None) -> Team:
    """Opponent-adjusted team ratings from the possessions through ``day``, started at a share of last season's."""
    a, t = lg.seasons[s], lg.teams
    w = a.n if day is None else a.n * (a.day <= day)
    rows = len(a.n)
    col = np.column_stack([a.off_team, a.def_team + t, np.full(rows, 2 * t), np.full(rows, 2 * t + 1)]).ravel()
    val = np.column_stack([np.full(rows, 5.0), np.full(rows, -5.0), np.ones(rows), a.side]).ravel()
    x = csr_matrix((val, col, np.arange(0, 4 * rows + 1, 4)), shape=(rows, 2 * t + 2))
    g = (x.T @ diags(w) @ x).toarray()
    r = x.T @ (100.0 * a.resp["pts"] * (w > 0))
    start = np.zeros(2 * t + 2)
    if last is not None:
        start[:t], start[t : 2 * t] = TEAM_CARRY * last.o / 5, TEAM_CARRY * last.d / 5
    pen = np.r_[np.full(2 * t, TEAM_LAMBDA), 1e-3, 1e-3]
    b = start + np.linalg.solve(g + np.diag(pen), r - g @ start)
    return Team(5 * b[:t], 5 * b[t : 2 * t], float(b[-2]), float(b[-1]))


# --------------------------------------------------------------- scoring


def later_games(lg: League, s: int, after: int | None, luck3: np.ndarray, level: int | None = None) -> Later:
    """Season ``s`` after day ``after`` (every game for ``None``), by floor.

    ``level``: the season whose scoring level and home court the rating brings along; default ``s`` itself.
    """
    a = lg.seasons[s]
    keep = np.flatnonzero(np.ones(len(a.n), bool) if after is None else a.day > after)
    _, floor = np.unique(a.floor[keep], return_inverse=True)
    size = floor.max() + 1
    signed = a.side[keep] * a.n[keep] / 100.0
    pick = csr_matrix((signed, (floor, np.arange(len(keep)))), shape=(size, len(keep)))
    x = a.x[keep]
    if level is not None and level != s:
        order = list(lg.seasons)
        x = x.tocoo()
        shift = 2 * (order.index(level) - order.index(s))
        x.col = np.where(x.col >= 2 * lg.people, x.col + shift, x.col)
        x = x.tocsr()
    game = np.zeros(size, int)
    game[floor] = a.game[keep]
    _, game = np.unique(game, return_inverse=True)
    sign = a.side[keep]
    return Later(
        (pick @ x).tocsr(), np.bincount(floor, sign * a.resp["pts"][keep], size),
        np.bincount(floor, sign * luck3[keep], size), np.bincount(floor, a.n[keep], size), game, game.max() + 1,
        2 * len(lg.seasons),
    )  # fmt: skip


def errors(lt: Later, beta: np.ndarray, *, luck_free: bool = False, scale: float = 1.0) -> np.ndarray:
    """Summed squared error per game (possession-weighted, per 100), as ``score.game_errors``."""
    b = beta
    if scale != 1.0:
        b = beta.copy()
        b[: len(b) - lt.tail] *= scale
    target = lt.margin - lt.luck if luck_free else lt.margin
    return np.bincount(lt.game, 1e4 * (target - lt.f @ b) ** 2 / lt.n, lt.n_games)


def carry_stats(lt: Later, beta: np.ndarray) -> tuple[float, float]:
    """``(A, B)`` of the best factor ``B / A`` on the players' part of ``beta`` in these games."""
    players = beta.copy()
    players[len(players) - lt.tail :] = 0.0
    p = lt.f @ players
    rest = lt.margin - lt.f @ (beta - players)
    return float((p * p / lt.n).sum()), float((p * rest / lt.n).sum())


def game_possessions(lt: Later) -> np.ndarray:
    return np.bincount(lt.game, lt.n, lt.n_games)
