"""NBA in-game WP reliability recheck (ACC-2026-0341): the table GoP's NBA game page chart is judged by.

Purpose
    Re-run the calibration (reliability) table of the WP that GoP's NBA game page charts, ``home_win_prob``
    as sdv-db writes it to ``nba.play_wp`` (``nba_game_page.score_win_prob`` -> ``nba_in_game_win_prob``),
    per season and pooled, with game-clustered bootstrap CIs, Brier / log loss / ECE, the 0.5-0.6 bin
    split by perspective, game phase, pregame favorite and prior source, and a sizing check of a post-hoc
    isotonic layer (fit on ``--iso-train``, scored on the evaluation seasons). The owner chose "ship
    as-is, recheck in April 2027" (2026-12-15); run this unchanged after the 2026-27 regular season.

Data source (read-only)
    Production Postgres ``nba.play_wp`` joined to ``nba.pbp``, SELECT only, inside a
    ``default_transaction_read_only=on`` session. The binning is the October 2026 check's (so the
    numbers compare): every play with a non-null ``home_win_prob`` (no end-of-game filter),
    ``width_bucket(p, 0, 1, 10)`` bins (bin 11 = p exactly 1.0), outcome ``home_score > away_score`` on the
    game's last ``nba.pbp`` row (by ``game_play_number``). Unlike October, a game counts only when
    ``nba.schedule`` marks it completed (the live writer fills ``play_wp`` mid-game) and its last pbp row is
    not tied (a data defect: some 2004-07 games end their pbp level), and its last-row winner matches the
    schedule's final (a truncated pbp can disagree, e.g. 401468786). The queries return the three flags per
    game (``final``, ``tie``, ``ymatch``); ``analyze`` drops those games and reports how many (``excluded``). ``all_seasons`` stays
    October's query verbatim, unfiltered, for comparison with October's number only.
    The published ESPN pbp releases carry no WP column; scoring them through ``score_win_prob`` is what
    ``wp_model_cards.py evaluate`` does for the card (live rows of the holdout season only), so the
    production table is the faithful source for what the page shows.

How to run
    No credentials live in this file or on a command line. ``pull`` runs ``psql`` with no connection
    arguments, so libpq reads ``PGSERVICE`` (a ``pg_service.conf`` entry) or ``PGHOST`` / ``PGPORT`` /
    ``PGDATABASE`` / ``PGUSER`` / ``PGPASSWORD`` (or ``~/.pgpass``) from the environment::

        uv run python tools/models/nba_prediction/nba_wp_reliability_recheck.py pull --out-dir .cache/wp_recheck
        uv run python tools/models/nba_prediction/nba_wp_reliability_recheck.py analyze --in-dir .cache/wp_recheck

    From a box without database access, write the queries and pipe them through ``ssh`` + ``psql``::

        uv run python tools/models/nba_prediction/nba_wp_reliability_recheck.py sql --out-dir .cache/wp_recheck
        ssh <db host> 'psql ...' < .cache/wp_recheck/cells.sql > .cache/wp_recheck/cells.csv   # and fine, all_seasons

    Seasons are sdv end years (2027 = 2026-27). Defaults: evaluate 2026 and 2027, context 2024 (out of the
    booster's training seasons 2022, 2023, 2025) and 2025, isotonic fit on 2024.

Expected outputs (in ``--in-dir``)
    ``recheck_results.json`` (every number below) and ``recheck_tables.md`` (the tables). Bootstrap:
    B = 2000 game resamples within season strata, percentile 95% CIs. Each table and cell draws from its
    own generator seeded by (20261215, its seasons and name), so a CI does not depend on what ran before
    it, and two runs are byte-identical. Log loss clips p to [1e-6, 1 - 1e-6]; ECE is the play-weighted mean |pred - obs| over
    the 11 bins (biased up under resampling, so its CI sits above the point).

Baselines for comparison
    * Oct 2026 (all seasons 2002-26, the booster before sdv-py #1075, 14.21M plays): the 0.5-0.6 bin
      predicted 0.559 vs 0.521 observed (+3.8 pts); ECE 0.0142.
    * Dec 2026 (snapshot 2026-12-15 17:29Z, the #1075 booster, sha256 ``b79d4bf7...``; this script's output):
      the October query over all seasons 2002-27: 0.557 vs 0.549 (+0.7 pts), ECE 0.0117.
      2025-26 (1,325 games, 642,472 plays): Brier 0.1448, log loss 0.4364, ECE 0.0128, 0.5-0.6 gap
      -0.2 pts [-4.5, +4.3]. 2026-27 through 2026-12-15 (381 games, 188,282 plays): Brier 0.1526,
      log loss 0.4521, ECE 0.0275, 0.5-0.6 gap +4.1 pts. Pooled: 0.5-0.6 gap +0.9; home WP < 0.1: 0.026
      predicted vs 0.043 observed (-1.7 pts, CI below zero), the one stable residual. Every 2024-2027
      game in that pull was final with an untied last row (nothing excluded). This script's CIs on the
      same pull are in ``recheck_tables.md``; per-table seeding moves them a few tenths of a point from
      the 2026-12-15 report's.
      Isotonic fit on 2023-24 failed the gate on 2025-26 (Brier 0.14480 -> 0.14585, ECE 0.0128 -> 0.0249).
    Act if a bin's game-clustered CI excludes zero in both 2025-26 and 2026-27, or if an isotonic map
    fit on earlier seasons improves the holdout Brier AND ECE.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import zlib
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl
from scipy.optimize import isotonic_regression

B = 2000
SEED = 20261215
BINS = list(range(1, 12))  # width_bucket(p, 0, 1, 10): 1..10, and 11 = p exactly 1.0
AWAY_BIN6 = -6  # away-perspective 0.5-0.6 bin: away WP 1 - p in [0.5, 0.6), i.e. home p in (0.4, 0.5]
DEFAULTS = {"evaluate": [2026, 2027], "context": [2024, 2025], "iso_train": [2024]}
OCT_2026 = {  # bin: (plays, mean_pred, obs), the October 2026 check
    1: (1120183, 0.039, 0.029), 2: (841915, 0.151, 0.160), 3: (769081, 0.250, 0.253), 4: (810199, 0.353, 0.330),
    5: (1073895, 0.452, 0.422), 6: (1997568, 0.559, 0.521), 7: (1586049, 0.650, 0.641), 8: (1999697, 0.748, 0.735),
    9: (1596847, 0.846, 0.847), 10: (2371974, 0.964, 0.969), 11: (37980, 1.000, 0.998),
}  # fmt: skip

#: Per game: the last pbp row's outcome, whether that row is tied, whether the schedule marks the game final,
#: and whether the outcome matches the schedule's final winner (DISTINCT ON breaks a play-number tie by pbp id).
_RES = (
    "SELECT DISTINCT ON (p.game_id) p.game_id, (p.home_score > p.away_score)::int AS y, "
    "(p.home_score = p.away_score)::int AS tie, (EXISTS (SELECT 1 FROM nba.schedule s "
    "WHERE s.game_id = p.game_id AND s.status_type_completed))::int AS final, "
    "COALESCE((SELECT max((s.home_score > s.away_score)::int) FROM nba.schedule s "
    "WHERE s.game_id = p.game_id AND s.status_type_completed) = (p.home_score > p.away_score)::int, false)::int "
    "AS ymatch FROM nba.pbp p {where} ORDER BY p.game_id, p.game_play_number DESC, p.id DESC"
)
#: October's per-game outcome, verbatim (no final or tie flag): ``all_seasons`` only.
_RES_OCT = (
    "SELECT DISTINCT ON (game_id) game_id, (home_score > away_score)::int AS y "
    "FROM nba.pbp {where} ORDER BY game_id, game_play_number DESC"
)


def _in(seasons: list[int]) -> str:
    return ", ".join(str(int(s)) for s in seasons)


def cells_sql(seasons: list[int]) -> str:
    """Per (game, phase, bin) sufficient statistics: n, sum p, sum p^2, sum ln p, sum ln(1 - p), y, tie, final."""
    s = _in(seasons)
    return (
        f"WITH res AS ({_RES.format(where=f'WHERE p.season IN ({s})')}), "
        "w AS (SELECT w.game_id, w.season, w.prior_source, (w.pregame_home_prob >= 0.5)::int AS home_fav, "
        "CASE WHEN w.period_number <= 2 THEN 'p1-2' WHEN w.period_number = 3 THEN 'p3' "
        "WHEN w.period_number = 4 THEN 'p4' ELSE 'ot' END AS phase, w.home_win_prob AS p, "
        "LEAST(GREATEST(w.home_win_prob, 1e-6), 1 - 1e-6) AS pc, r.y, r.tie, r.final, r.ymatch "
        f"FROM nba.play_wp w JOIN res r USING (game_id) WHERE w.season IN ({s}) AND w.home_win_prob IS NOT NULL), "
        "cells AS (SELECT game_id, season, prior_source, home_fav, phase, width_bucket(p, 0, 1, 10) AS bin, p, pc, y, "
        "tie, final, ymatch FROM w UNION ALL "
        f"SELECT game_id, season, prior_source, home_fav, phase, {AWAY_BIN6} AS bin, p, pc, y, tie, final, ymatch "
        "FROM w WHERE p > 0.4 AND p <= 0.5) "
        "SELECT game_id, season, prior_source, home_fav, phase, bin, count(*) AS n, sum(p) AS sp, sum(p * p) AS sp2, "
        "sum(ln(pc)) AS slp, sum(ln(1 - pc)) AS sl1p, max(y) AS y, max(tie) AS tie, max(final) AS final, "
        "max(ymatch) AS ymatch "
        "FROM cells GROUP BY 1, 2, 3, 4, 5, 6 ORDER BY 1, 5, 6"
    )


def fine_sql(seasons: list[int]) -> str:
    """Per (season, final, tie, 0.005 fine bin): n, sum p, sum y (the isotonic sizing check)."""
    s = _in(seasons)
    return (
        f"WITH res AS ({_RES.format(where=f'WHERE p.season IN ({s})')}) "
        "SELECT w.season, r.final, r.tie, r.ymatch, width_bucket(w.home_win_prob, 0, 1, 200) AS fbin, count(*) AS n, "
        "sum(w.home_win_prob) AS sp, sum(r.y) AS sy FROM nba.play_wp w JOIN res r USING (game_id) "
        f"WHERE w.season IN ({s}) AND w.home_win_prob IS NOT NULL GROUP BY 1, 2, 3, 4, 5 ORDER BY 1, 2, 3, 4, 5"
    )


def all_seasons_sql() -> str:
    """October's query verbatim (unfiltered, comparison only): every season, 11 bins (plays, mean_pred, obs)."""
    return (
        f"WITH res AS ({_RES_OCT.format(where='')}) "
        "SELECT width_bucket(w.home_win_prob, 0, 1, 10) AS bin, count(*) AS plays, "
        "round(avg(w.home_win_prob)::numeric, 4) AS mean_pred, round(avg(r.y)::numeric, 4) AS obs "
        "FROM nba.play_wp w JOIN res r USING (game_id) WHERE w.home_win_prob IS NOT NULL GROUP BY 1 ORDER BY 1"
    )


def queries(evaluate: list[int], context: list[int]) -> dict[str, str]:
    seasons = sorted(set(evaluate) | set(context))
    return {
        name: f"\\copy ({q}) TO STDOUT WITH CSV HEADER\n"
        for name, q in (("cells", cells_sql(seasons)), ("fine", fine_sql(seasons)), ("all_seasons", all_seasons_sql()))
    }


def pull(out_dir: Path, evaluate: list[int], context: list[int]) -> None:
    """Run the three queries through ``psql`` (read-only session) and write ``<name>.csv``.

    The connection comes from libpq's environment (``PGSERVICE`` or ``PG*``), never from an argument, so
    no secret reaches the process list or a traceback.
    """
    out_dir.mkdir(parents=True, exist_ok=True)
    ours = "-c default_transaction_read_only=on -c statement_timeout=900000"
    env = os.environ | {"PGOPTIONS": f"{os.environ.get('PGOPTIONS', '')} {ours}".strip()}  # ours last: they win
    for name, q in queries(evaluate, context).items():
        with open(out_dir / f"{name}.csv", "wb") as fh:
            cmd = ["psql", "-X", "-q", "-v", "ON_ERROR_STOP=1"]
            rc = subprocess.run(cmd, input=q.encode(), stdout=fh, env=env, check=False).returncode
        if rc != 0:
            raise SystemExit(f"psql exited {rc} on the {name} query (check PGSERVICE / PG* in the environment)")
        print(out_dir / f"{name}.csv", file=sys.stderr)


# ---------------------------------------------------------------- analysis


def _ci(x: np.ndarray) -> list[float]:
    return [float(np.percentile(x, 2.5)), float(np.percentile(x, 97.5))]


def _label(season: int) -> str:
    return f"{season - 1}-{str(season)[2:]}"


def _rng(key: str) -> np.random.Generator:
    """A generator of its own per table or cell, so a CI never depends on what was drawn before it."""
    return np.random.default_rng([SEED, zlib.crc32(key.encode("utf-8"))])


#: Games that count: final in the schedule, and not tied on the last pbp row.
#: The outcome is the last pbp row's; it must also agree with the schedule's final winner (``ymatch``).
COUNTED = (pl.col("final") == 1) & (pl.col("tie") == 0) & (pl.col("ymatch") == 1)


class Recheck:
    """The analysis of one pull: reliability, diagnostics and the isotonic sizing check."""

    def __init__(self, cells: pl.DataFrame, fine: pl.DataFrame) -> None:
        assert cells["game_id"].dtype == pl.Int64, "game_id must load as Int64"
        for frame in (cells, fine):
            if not {"final", "tie", "ymatch"} <= set(frame.columns):
                raise ValueError("pull with this script: the final / tie / ymatch flags are missing")
        dropped = cells.filter(~COUNTED & (pl.col("bin") > 0))
        self.excluded = {
            str(s): {
                "games": g["game_id"].n_unique(),
                "plays": int(g["n"].sum()),
                "not_final": g.filter(pl.col("final") == 0)["game_id"].n_unique(),
                "tied_last_row": g.filter(pl.col("tie") == 1)["game_id"].n_unique(),
                "winner_mismatch": g.filter((pl.col("final") == 1) & (pl.col("tie") == 0) & (pl.col("ymatch") == 0))[
                    "game_id"
                ].n_unique(),
            }
            for (s,), g in dropped.group_by("season")
        }
        cells, fine = cells.filter(COUNTED), fine.filter(COUNTED)
        self.cells = cells.with_columns(
            brier=pl.col("sp2") - 2 * pl.col("y") * pl.col("sp") + pl.col("n") * pl.col("y"),
            ll=-(pl.col("y") * pl.col("slp") + (1 - pl.col("y")) * pl.col("sl1p")),
            sy=pl.col("n") * pl.col("y"),
        )
        self.fine = fine

    @staticmethod
    def _weights(season_of_game: np.ndarray, key: str) -> np.ndarray:
        """B x G multinomial resampling counts of games, stratified by season (game-clustered bootstrap)."""
        rng = _rng(key)
        w = np.zeros((B, len(season_of_game)))
        for s in np.unique(season_of_game):
            idx = np.flatnonzero(season_of_game == s)
            w[:, idx] = rng.multinomial(len(idx), np.full(len(idx), 1 / len(idx)), size=B)
        return w

    def reliability(self, seasons: list[int]) -> dict[str, Any]:
        df = self.cells.filter(pl.col("season").is_in(seasons) & (pl.col("bin") > 0))
        per_game = (
            df.group_by("game_id", "season").agg(pl.col("brier", "ll", "n").sum(), pl.col("y").max()).sort("game_id")
        )
        games = per_game["game_id"].to_list()
        gi = {g: i for i, g in enumerate(games)}
        mats = {c: np.zeros((len(games), len(BINS))) for c in ("n", "sp", "sy")}
        for g, b, n, sp, sy in df.group_by("game_id", "bin").agg(pl.col("n", "sp", "sy").sum()).iter_rows():
            for c, v in (("n", n), ("sp", sp), ("sy", sy)):
                mats[c][gi[g], b - 1] += v
        N, SP, SY = mats["n"], mats["sp"], mats["sy"]
        W = self._weights(per_game["season"].to_numpy(), f"reliability|{sorted(seasons)}")
        wn, wsp, wsy = W @ N, W @ SP, W @ SY
        n_b, sp_b, sy_b = N.sum(0), SP.sum(0), SY.sum(0)
        rows = []
        for j, b in enumerate(BINS):
            if n_b[j] == 0:
                continue
            ok = wn[:, j] > 0
            obs_b, gap_b = wsy[ok, j] / wn[ok, j], (wsp[ok, j] - wsy[ok, j]) / wn[ok, j]
            mp, ob = sp_b[j] / n_b[j], sy_b[j] / n_b[j]
            rows.append({"bin": b, "n": int(n_b[j]), "games": int((N[:, j] > 0).sum()), "mean_pred": mp,
                         "obs": ob, "gap": mp - ob, "obs_ci": _ci(obs_b), "gap_ci": _ci(gap_b)})  # fmt: skip
        ntot = n_b.sum()
        br, ll, ng = (per_game[c].to_numpy().astype(float) for c in ("brier", "ll", "n"))
        wtot = W @ ng
        return {
            "games": len(games),
            "plays": int(ntot),
            "home_win_rate": float(per_game["y"].mean()),  # type: ignore[arg-type]
            "calibration_in_the_large": float((sp_b.sum() - sy_b.sum()) / ntot),
            "brier": float(br.sum() / ntot),
            "brier_ci": _ci((W @ br) / wtot),
            "log_loss": float(ll.sum() / ntot),
            "log_loss_ci": _ci((W @ ll) / wtot),
            "ece": float(np.abs(sp_b - sy_b).sum() / ntot),
            "ece_ci": _ci(np.abs(wsp - wsy).sum(1) / wn.sum(1)),
            "bins": rows,
        }

    def _cell(self, sub: pl.DataFrame, label: str, *, away: bool) -> dict[str, Any]:
        g = sub.group_by("game_id", "season").agg(pl.col("n", "sp", "sy").sum()).sort("game_id")
        if g.height == 0:  # e.g. no overtime play in the bin yet
            return {"cell": label, "n": 0, "games": 0}
        n, sp, sy = (g[c].to_numpy().astype(float) for c in ("n", "sp", "sy"))
        if away:  # away WP = 1 - p, away won = 1 - y
            sp, sy = n - sp, n - sy
        W = self._weights(g["season"].to_numpy(), f"cell|{sorted(g['season'].unique().to_list())}|{label}")
        mp, ob = sp.sum() / n.sum(), sy.sum() / n.sum()
        return {"cell": label, "n": int(n.sum()), "games": len(n), "mean_pred": mp, "obs": ob, "gap": mp - ob,
                "gap_ci": _ci((W @ sp - W @ sy) / (W @ n))}  # fmt: skip

    def diagnostics(self, seasons: list[int]) -> list[dict[str, Any]]:
        df = self.cells.filter(pl.col("season").is_in(seasons))
        b6 = df.filter(pl.col("bin") == 6)
        out = [
            self._cell(b6, "home WP in [0.5,0.6)", away=False),
            self._cell(df.filter(pl.col("bin") == AWAY_BIN6), "away WP in [0.5,0.6)", away=True),
        ]
        out += [
            self._cell(b6.filter(pl.col("phase") == ph), f"phase {ph}", away=False) for ph in ("p1-2", "p3", "p4", "ot")
        ]
        for col in ("home_fav", "prior_source"):
            out += [
                self._cell(b6.filter(pl.col(col) == k), f"{col}={k}", away=False)
                for k in sorted(b6[col].unique().to_list())
            ]
        out.append(self._cell(df.filter(pl.col("bin").is_in([4, 5, 6])), "home bins 4-6 (p in [0.3,0.6))", away=False))
        return out

    def _fine(self, seasons: list[int]) -> pl.DataFrame:
        return (
            self.fine.filter(pl.col("season").is_in(seasons))
            .group_by("fbin")
            .agg(pl.col("n", "sp", "sy").sum())
            .sort("fbin")
        )

    def fit_isotonic(self, seasons: list[int]) -> np.ndarray:
        """Count-weighted isotonic map on the 0.005 fine bins, as a value per fine bin 1..201."""
        t = self._fine(seasons)
        x, y, w = (t["sp"] / t["n"]).to_numpy(), (t["sy"] / t["n"]).to_numpy(), t["n"].to_numpy().astype(float)
        fitted = np.clip(isotonic_regression(y, weights=w, increasing=True).x, 1e-6, 1 - 1e-6)
        allb = np.arange(1, 202)
        return np.interp(np.where(allb == 201, 1.0, (allb - 0.5) / 200), x, fitted)

    def score_map(self, seasons: list[int], m: np.ndarray | None) -> dict[str, Any]:
        """Brier / log loss / ECE of the fine-bin means (``m=None``) or of the map (exact for a 0.005 lookup)."""
        h = self._fine(seasons)
        n, sp, sy = (h[c].to_numpy().astype(float) for c in ("n", "sp", "sy"))
        p = sp / n if m is None else m[h["fbin"].to_numpy() - 1]
        pc = np.clip(p, 1e-6, 1 - 1e-6)
        cb = np.where(p >= 1.0, 11, np.floor(p * 10).astype(int) + 1)
        in6 = cb == 6
        return {
            "brier": float((n * p**2 - 2 * p * sy + sy).sum() / n.sum()),
            "log_loss": float(-(sy * np.log(pc) + (n - sy) * np.log(1 - pc)).sum() / n.sum()),
            "ece": float(sum(abs((n * p)[cb == k].sum() - sy[cb == k].sum()) for k in BINS) / n.sum()),
            "bin6": {"n": int(n[in6].sum()), "mean_pred": float((n * p)[in6].sum() / n[in6].sum()),
                     "obs": float(sy[in6].sum() / n[in6].sum())},
        }  # fmt: skip

    def run(self, evaluate: list[int], context: list[int], iso_train: list[int]) -> dict[str, Any]:
        sets = {_label(s): [s] for s in evaluate}
        if len(evaluate) > 1:
            sets["pooled " + " + ".join(_label(s) for s in evaluate)] = evaluate
        res: dict[str, Any] = {
            "bootstrap": {"B": B, "seed": SEED, "cluster": "game", "strata": "season", "level": 0.95},
            "seasons": {"evaluate": evaluate, "context": context, "iso_train": iso_train},
            "excluded": self.excluded,
            "reliability": {k: self.reliability(v) for k, v in sets.items()},
        }
        res["reliability"] |= {f"{_label(s)} (context)": self.reliability([s]) for s in context}
        res["diagnostics"] = {k: self.diagnostics(v) for k, v in sets.items()}
        maps = {
            f"fit {'+'.join(map(_label, iso_train))}": (
                iso_train,
                [[s] for s in evaluate] + ([evaluate] if len(evaluate) > 1 else []),
            )
        }
        if len(evaluate) > 1:  # the later map also sees every evaluation season but the last
            train = iso_train + evaluate[:-1]
            maps[f"fit {'+'.join(map(_label, train))}"] = (train, [[evaluate[-1]]])
        res["isotonic"] = {}
        for name, (train, tests) in maps.items():
            m = self.fit_isotonic(train)
            res["isotonic"][name] = {
                "train": train,
                "holdout": {"+".join(map(_label, t)): {"raw": self.score_map(t, None), "isotonic": self.score_map(t, m)} for t in tests},
                "map_at_bin_centers": {f"{c:.2f}": float(m[int(c * 200)]) for c in np.arange(0.05, 1.0, 0.1)},
            }  # fmt: skip
        return res


def tables(res: dict[str, Any], all_seasons: pl.DataFrame | None) -> str:
    lbl = {b: f"{(b - 1) / 10:.1f}-{b / 10:.1f}" for b in range(1, 11)} | {11: "=1.0"}

    def pts(x: float) -> str:
        return f"{100 * x:+.1f}"

    def cis(c: list[float]) -> str:
        return f"[{pts(c[0])}, {pts(c[1])}]"

    out = [
        f"Game-clustered bootstrap: B={B}, seed {SEED} per table, games resampled within season; 95% percentile CIs."
    ]
    excl = res["excluded"] or {
        "none": {"games": 0, "plays": 0, "not_final": 0, "tied_last_row": 0, "winner_mismatch": 0}
    }
    out.append("Excluded games (not final, tied last pbp row, or a winner that differs from the schedule): " + "; ".join(
        f"{s}: {e['games']} games / {e['plays']:,} plays ({e['not_final']} not final, {e['tied_last_row']} tied, {e['winner_mismatch']} winner differs from the schedule)"
        for s, e in sorted(excl.items())))  # fmt: skip
    for k, r in res["reliability"].items():
        out += [f"\n## {k}: {r['games']:,} games, {r['plays']:,} plays, home win rate {r['home_win_rate']:.3f}\n",
                "| bin | n | mean pred | observed [95% CI] | gap, pts [95% CI] |", "|---|---:|---:|---:|---:|"]  # fmt: skip
        out += [
            f"| {lbl[b['bin']]} | {b['n']:,} | {b['mean_pred']:.3f} | {b['obs']:.3f} [{b['obs_ci'][0]:.3f}, {b['obs_ci'][1]:.3f}] "
            f"| {pts(b['gap'])} {cis(b['gap_ci'])} |"
            for b in r["bins"]
        ]
        out.append(
            f"\nBrier {r['brier']:.4f} [{r['brier_ci'][0]:.4f}, {r['brier_ci'][1]:.4f}]; log loss {r['log_loss']:.4f} "
            f"[{r['log_loss_ci'][0]:.4f}, {r['log_loss_ci'][1]:.4f}]; ECE {r['ece']:.4f} [{r['ece_ci'][0]:.4f}, "
            f"{r['ece_ci'][1]:.4f}]; calibration-in-the-large {pts(r['calibration_in_the_large'])} pts"
        )
    out += [
        "\n## October's query on every season, against Oct 2026\n",
        "| bin | Oct 2026 pred / obs | now pred / obs |",
        "|---|---:|---:|",
    ]
    now = {} if all_seasons is None else {int(r["bin"]): r for r in all_seasons.iter_rows(named=True)}
    for b, (_, mp, ob) in OCT_2026.items():
        cur = f"{now[b]['mean_pred']:.3f} / {now[b]['obs']:.3f}" if b in now else "-"
        out.append(f"| {lbl[b]} | {mp:.3f} / {ob:.3f} | {cur} |")
    for k, cells in res["diagnostics"].items():
        out += [
            f"\n## 0.5-0.6 bin diagnostics, {k}\n",
            "| cell | n | games | pred | obs | gap, pts [95% CI] |",
            "|---|---:|---:|---:|---:|---:|",
        ]
        out += [
            f"| {c['cell']} | {c['n']:,} | {c['games']:,} | {c['mean_pred']:.3f} | {c['obs']:.3f} | {pts(c['gap'])} {cis(c['gap_ci'])} |"
            for c in cells
            if c["n"]
        ]
    out += ["\n## Isotonic sizing check (gate: Brier and ECE must not worsen)\n",
            "| map | scored on | Brier raw -> iso | log loss raw -> iso | ECE raw -> iso |", "|---|---|---|---|---|"]  # fmt: skip
    for name, it in res["isotonic"].items():
        for t, v in it["holdout"].items():
            a, i = v["raw"], v["isotonic"]
            out.append(
                f"| {name} | {t} | {a['brier']:.5f} -> {i['brier']:.5f} | {a['log_loss']:.5f} -> {i['log_loss']:.5f} | {a['ece']:.4f} -> {i['ece']:.4f} |"
            )
    return "\n".join(out) + "\n"


def analyze(in_dir: Path, evaluate: list[int], context: list[int], iso_train: list[int]) -> dict[str, Any]:
    cells = pl.read_csv(in_dir / "cells.csv", infer_schema_length=None, schema_overrides={"game_id": pl.Int64})
    fine = pl.read_csv(in_dir / "fine.csv", infer_schema_length=None)
    res = Recheck(cells, fine).run(evaluate, context, iso_train)
    all_path = in_dir / "all_seasons.csv"
    all_seasons = pl.read_csv(all_path) if all_path.exists() else None
    (in_dir / "recheck_results.json").write_text(json.dumps(res, indent=1) + "\n", encoding="utf-8", newline="\n")
    (in_dir / "recheck_tables.md").write_text(tables(res, all_seasons), encoding="utf-8", newline="\n")
    return res


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("sql", "pull", "analyze"):
        p = sub.add_parser(name)
        p.add_argument("--out-dir" if name != "analyze" else "--in-dir", type=Path, default=Path(".cache/wp_recheck"))
        p.add_argument("--evaluate", type=int, nargs="+", default=DEFAULTS["evaluate"])
        p.add_argument("--context", type=int, nargs="*", default=DEFAULTS["context"])
        p.add_argument("--iso-train", type=int, nargs="+", default=DEFAULTS["iso_train"])
    args = ap.parse_args(argv)
    if args.cmd == "sql":
        args.out_dir.mkdir(parents=True, exist_ok=True)
        for name, q in queries(args.evaluate, args.context).items():
            (args.out_dir / f"{name}.sql").write_text(q, encoding="utf-8", newline="\n")
            print(args.out_dir / f"{name}.sql")
    elif args.cmd == "pull":
        pull(args.out_dir, args.evaluate, args.context)
    else:
        analyze(args.in_dir, args.evaluate, args.context, args.iso_train)
        print(args.in_dir / "recheck_tables.md")
    return 0


if __name__ == "__main__":
    sys.exit(main())
