"""Soundness gate for the naive (spread-free) WPA that cfbWAR uses.

Owner decision 4 (spec ``2026-12-13-cfbwar-design.md`` §10): every WPA in cfbWAR is the naive WPA
built on ``wp_before_naive``, and before any model work it must be shown sound. This script runs
the three checks on the published ESPN CFB play-by-play release, for the naive columns and, as a
like-for-like reference, the spread columns:

(a) zero-sum within a play: offense and defense WPA mirror, and so do home and away WPA;
(b) the per-game sum of home-perspective WPA equals the final result (1/0) minus the opening
    home WP, split into the end-of-game term and the play-to-play chain gaps;
(c) correlation with the spread ``wpa`` on scrimmage plays (Pearson, Spearman, OLS slope).

Two derivations are measured:

* ``pub``: the release's own ``wpa_naive`` = ``wp_after_naive - wp_before_naive``
  (``_apply_wp_derivation`` in ``sportsdataverse/cfb/cfb_pbp.py``), home view
  ``home_wp_after_naive - home_wp_before_naive``. ``wpa`` is the same with no suffix.
* ``chain``: the shipped ``_chained_naive_wpa`` of ``sportsdataverse/cfb/cfb_player_war.py``, run on
  each suffix's columns (imported, not copied). Each real (non-Timeout) row's home WPA is the next real row's
  ``home_wp_before``
  minus its own, in ``game_play_number`` order; the game's last real row takes the final result (1/0) minus
  its own. This is
  the NFL convention sdv-py already ships (``home_wpa = lead(home_wp) - home_wp`` in
  ``sportsdataverse/nfl/ep_wp.py``, nflfastR ``add_wp_variables``), which nflWAR consumes.
  Timeout rows get 0, as they do in ``pub``. The last row of a truncated feed (its last end
  score is not the box score's final) gets null: the rest of the game is missing, and ``pub``
  there carries a 1/0 forced from the truncated score. A row whose next real ``home_wp_before``
  is null (the overtime shootout attempts ``_ot_shootout_state_wp`` leaves unknown) keeps
  ``pub``. The offense view is the home view signed by ``start.pos_team.id``; the defense view
  is its negative, and away is the negative of home, so (a) holds by construction.
* ``shipped``: what ``cfb_player_war`` fits, ``_prepare``'s ``wpa`` (regular season): the chain with each
  touchdown valued before its try (``_touchdown_wpa``); ``try_wpa`` is what that leaves out.

(b) holds for ``chain`` by construction (it telescopes), except on games with a null-WPA row; ``shipped``
misses it by the game's ``try_wpa``. The evidence is the per-type gap table: chain and shipped against the
published ``wp_after`` by ``type.text`` (``--gap-seasons``, which need ``cfb_schedules_<season>.parquet``
next to the pbp).

Usage::

    .venv/Scripts/python.exe -X utf8 tools/models/cfb_player_war/check_naive_wpa.py <pbp_dir> \
        [--seasons 2010 2014 2019 2024 2025 2026] [--gap-seasons 2024 2025 2026] [--fails <csv>]

``<pbp_dir>`` holds ``espn_cfb_pbp_play_by_play_<season>.parquet`` from the release tag
``espn_cfb_pbp`` (``https://github.com/sportsdataverse/sportsdataverse-data/releases``).
"""

from __future__ import annotations

import argparse
import importlib
from pathlib import Path

import polars as pl

from sportsdataverse.cfb._season_type import _attach_season_type

# the package re-exports the function under the module's name; import_module returns the module itself
WAR = importlib.import_module("sportsdataverse.cfb.cfb_player_war")

SUFFIXES = {"naive": "_naive", "spread": ""}
COLS = [
    "game_id",
    "game_play_number",
    "season_type",
    "type.text",
    "period.number",
    "start.pos_team.id",
    "homeTeamId",
    "status_type_completed",
    "homeFinalScore",
    "awayFinalScore",
    "end.homeScore",
    "end.awayScore",
    "scrimmage_play",
    "end.pos_team.id",
    "homeTeamSpread",
    "gameSpreadAvailable",
] + [
    f"{c}{s}"
    for s in SUFFIXES.values()
    for c in (
        "wp_before",
        "wp_after",
        "def_wp_before",
        "def_wp_after",
        "home_wp_before",
        "away_wp_before",
        "home_wp_after",
        "away_wp_after",
        "wpa",
    )
]
TOL = 1e-6  # float32 storage: differences below this are rounding
GAME_TOL = 0.01  # a game whose sum misses by more than one point of WP fails (b)
REAL = pl.col("type.text").fill_null("") != "Timeout"
HOME = pl.col("start.pos_team.id") == pl.col("homeTeamId")


def load(path: Path) -> pl.DataFrame:
    df = (
        pl.read_parquet(path, columns=COLS)
        .with_row_index("_row")  # the release's row order is the pipeline's play order
        .with_columns(pl.col(pl.Float32).cast(pl.Float64))
    )
    assert df.schema["start.pos_team.id"] == df.schema["homeTeamId"], "join-key dtype mismatch"
    result = (
        pl.when(pl.col("homeFinalScore") > pl.col("awayFinalScore"))
        .then(1.0)
        .when(pl.col("homeFinalScore") < pl.col("awayFinalScore"))
        .then(0.0)
    )
    return with_chain(df.with_columns(result=result))


CHAIN_INPUTS = [
    "_row",
    "game_id",
    "game_play_number",
    "type.text",
    "start.pos_team.id",
    "homeTeamId",
    "status_type_completed",
    "homeFinalScore",
    "awayFinalScore",
    "end.homeScore",
    "end.awayScore",
]


def with_chain(df: pl.DataFrame) -> pl.DataFrame:
    """Add ``home_wpa_{pub,chain}{sfx}`` and the offense-view ``wpa_chain{sfx}`` for both suffixes; the chain is
    the shipped ``_chained_naive_wpa`` on that suffix's home WP columns. ``_at_last`` and ``feed_complete``
    label the rows for the diagnostics (the shipped function decides them the same way, with the game also
    marked completed)."""
    last_real = pl.when(REAL).then(pl.col("game_play_number")).max().over("game_id")
    at_last = pl.col("game_play_number") == last_real
    complete = (pl.col("end.homeScore").filter(at_last).first() == pl.col("homeFinalScore").first()) & (
        pl.col("end.awayScore").filter(at_last).first() == pl.col("awayFinalScore").first()
    )
    out = df.with_columns(_at_last=at_last).with_columns(feed_complete=complete.over("game_id"))
    for sfx in SUFFIXES.values():
        names = {f"home_wp_before{sfx}": "home_wp_before_naive", f"home_wp_after{sfx}": "home_wp_after_naive"}
        chain = WAR._chained_naive_wpa(df.select(*CHAIN_INPUTS, *names).rename(names)).select(
            "_row", pl.col("wpa").alias(f"wpa_chain{sfx}")
        )
        out = out.join(chain, on="_row", how="left", maintain_order="left").with_columns(
            (pl.col(f"home_wp_after{sfx}") - pl.col(f"home_wp_before{sfx}")).alias(f"home_wpa_pub{sfx}"),
            pl.when(HOME)
            .then(pl.col(f"wpa_chain{sfx}"))
            .otherwise(-pl.col(f"wpa_chain{sfx}"))
            .alias(f"home_wpa_chain{sfx}"),
        )
    return out


def check_a(df: pl.DataFrame, sfx: str) -> dict:
    """Zero-sum within a play for the published columns, on rows with a non-null WPA."""
    sign = pl.when(HOME).then(1.0).otherwise(-1.0)
    off = pl.col(f"wpa{sfx}")
    dfn = pl.col(f"def_wp_after{sfx}") - pl.col(f"def_wp_before{sfx}")
    h = pl.col(f"home_wp_after{sfx}") - pl.col(f"home_wp_before{sfx}")
    a = pl.col(f"away_wp_after{sfx}") - pl.col(f"away_wp_before{sfx}")
    d = df.filter(off.is_not_null())
    tests = {
        "wpa=after-before": off - (pl.col(f"wp_after{sfx}") - pl.col(f"wp_before{sfx}")),
        "off+def": off + dfn,
        "home+away": h + a,
        "home-sign*off": h - sign * off,
        "home_before+away_before-1": pl.col(f"home_wp_before{sfx}") + pl.col(f"away_wp_before{sfx}") - 1,
    }
    r = {"rows": d.height, "null_wpa": df.height - d.height}
    for k, e in tests.items():
        r[k] = (d.select(e.abs().max()).item(), d.filter(e.abs() > TOL).height)
    r["timeout_rows_nonzero_wpa"] = d.filter(~REAL & (off.abs() > TOL)).height
    return r


def check_b(df: pl.DataFrame, sfx: str, kind: str) -> pl.DataFrame:
    """Per completed game: the sum of home WPA vs result - opening home WP, with its decomposition.

    Timeout rows are left out: both derivations give them 0, and their ``home_wp_before`` is the
    stale start of the play before, so the opening is the first real row's.
    """
    hwb, hwa, wpa = f"home_wp_before{sfx}", f"home_wp_after{sfx}", f"home_wpa_{kind}{sfx}"
    ok = pl.col(wpa).is_not_null() & pl.col(hwb).is_not_null()
    return (
        df.filter((pl.col("status_type_completed") == True) & REAL)  # noqa: E712
        .sort("_row")
        .group_by("game_id", maintain_order=True)
        .agg(
            season_type=pl.col("season_type").first(),
            plays=pl.len(),
            null_rows=(~ok).sum(),
            null_wp_rows=pl.col(hwb).is_null().sum(),
            feed_complete=pl.col("feed_complete").first(),
            max_period=pl.col("period.number").max(),
            result=pl.col("result").first(),
            opening=pl.col(hwb).filter(ok).first(),
            wpa_sum=pl.col(wpa).filter(ok).sum(),
            # pub = (last home_wp_after - result) + sum of (home_wp_after[i] - home_wp_before[i+1])
            end_gap=pl.col(hwa).filter(ok).last() - pl.col("result").first(),
            chain_gap=(pl.col(hwa) - pl.col(hwb).shift(-1)).filter(ok).head(pl.len() - 1).sum(),
            final_home=pl.col("homeFinalScore").first(),
            final_away=pl.col("awayFinalScore").first(),
            last_end_home=pl.col("end.homeScore").last(),
            last_end_away=pl.col("end.awayScore").last(),
        )
        .with_columns(
            err=pl.col("wpa_sum") - (pl.col("result") - pl.col("opening")),
            ot=pl.col("max_period") > 4,
            truncated=pl.col("feed_complete") == False,  # noqa: E712
        )
    )


def summarize_b(g: pl.DataFrame) -> str:
    s = g.filter(pl.col("result").is_not_null() & pl.col("err").is_not_null())
    e = s["err"].abs()
    q = {p: e.quantile(p) for p in (0.5, 0.9, 0.99)}
    return (
        f"games={g.height} scored={s.height} |err| p50={q[0.5]:.4f} p90={q[0.9]:.4f} p99={q[0.99]:.4f} "
        f"max={e.max():.4f} n>0.01={int((e > 0.01).sum())} n>0.05={int((e > 0.05).sum())} "
        f"n>0.10={int((e > 0.10).sum())} n>0.25={int((e > 0.25).sum())}"
    )


def _stats(x: str, y: str) -> list[pl.Expr]:
    return [
        pl.len().alias("n"),
        pl.corr(x, y).alias("pearson"),
        pl.corr(x, y, method="spearman").alias("spearman"),
        (pl.cov(x, y) / pl.col(y).var()).alias("slope"),  # OLS of x on y
        pl.col(x).mean().alias("mean_x"),
        pl.col(y).mean().alias("mean_y"),
        (pl.col(x) - pl.col(y)).abs().mean().alias("mad"),
        (pl.col(x).std() / pl.col(y).std()).alias("sd_ratio"),
    ]


def check_c(df: pl.DataFrame, x: str, y: str, by_spread: bool = False) -> str:
    d = df.filter((pl.col("scrimmage_play") == True) & pl.col(x).is_not_null() & pl.col(y).is_not_null())  # noqa: E712
    r = d.select(_stats(x, y)).row(0, named=True)
    out = f"{x} ~ {y}: " + " ".join(f"{k}={v:.4f}" if isinstance(v, float) else f"{k}={v}" for k, v in r.items())
    if by_spread:
        # the naive model has no pregame line; how far apart the two run by the size of the line
        b = (
            d.with_columns(
                abs_spread=pl.when(pl.col("gameSpreadAvailable") == True)  # noqa: E712
                .then(pl.col("homeTeamSpread").abs())
                .otherwise(None)
            )
            .with_columns(
                bucket=pl.when(pl.col("abs_spread").is_null())
                .then(pl.lit("no line"))
                .when(pl.col("abs_spread") < 7)
                .then(pl.lit("<7"))
                .when(pl.col("abs_spread") < 14)
                .then(pl.lit("7-14"))
                .when(pl.col("abs_spread") < 21)
                .then(pl.lit("14-21"))
                .otherwise(pl.lit(">=21"))
            )
            .group_by("bucket")
            .agg(_stats(x, y))
            .sort("bucket")
        )
        for row in b.iter_rows(named=True):
            out += f"\n      |line| {row['bucket']}: n={row['n']} pearson={row['pearson']:.4f} "
            out += f"slope={row['slope']:.4f} sd_ratio={row['sd_ratio']:.4f}"
    return out


def type_gap(pbp_dir: Path, season: int) -> pl.DataFrame:
    """Regular season, real rows except each game's last: the offense-view gap to the published WPA
    (``wp_after - wp_before``) of the chain before the try fix (``wpa + try_wpa``) and of the shipped ``wpa``,
    by ``type.text``."""
    pbp = _attach_season_type(pl.read_parquet(pbp_dir / f"espn_cfb_pbp_play_by_play_{season}.parquet"))
    cols = [*WAR.PBP_COLUMNS, *(["fixed_drive"] if "fixed_drive" in pbp.columns else [])]
    pbp = pbp.select(cols).with_columns(pl.col("season").cast(pl.Int64)).with_row_index("_row")
    sched = pl.read_parquet(pbp_dir / f"cfb_schedules_{season}.parquet")
    prepared = WAR._prepare(pbp, WAR._fbs_flags(sched))
    sign = pl.when(HOME).then(1.0).otherwise(-1.0)
    pub = sign * (pl.col("home_wp_after_naive") - pl.col("home_wp_before_naive"))
    last = pl.col("game_play_number") == pl.when(REAL).then(pl.col("game_play_number")).max().over("game_id")
    d = prepared.filter(REAL & ~last & pl.col("wpa").is_not_null() & pub.is_not_null()).with_columns(
        before=pl.col("wpa") + pl.col("try_wpa").fill_null(0.0) - pub, after=pl.col("wpa") - pub
    )
    return (
        d.group_by("type.text")
        .agg(
            pl.len().alias("n"),
            pl.col("before").mean().alias("mean_before"),
            pl.col("before").abs().mean().alias("abs_before"),
            pl.col("after").mean().alias("mean_after"),
            pl.col("after").abs().mean().alias("abs_after"),
            pl.col("before").abs().sum().alias("sum_abs_before"),
        )
        .sort("sum_abs_before", descending=True)
    )


def print_type_gap(t: pl.DataFrame, season: int, top: int = 12) -> None:
    keep = t.head(top).vstack(t.slice(top).filter(pl.col("type.text").str.contains("Touchdown")))
    print(f"\n#### {season}: gap to published WPA by type (offense view; top {top} by sum|gap| plus touchdowns)\n")
    print("| type | n | chain - pub mean | mean abs | shipped - pub mean | mean abs |\n|---|---|---|---|---|---|")
    for r in keep.iter_rows(named=True):
        print(
            f"| {r['type.text']} | {r['n']:,} | {r['mean_before']:+.4f} | {r['abs_before']:.4f} "
            f"| {r['mean_after']:+.4f} | {r['abs_after']:.4f} |"
        )


def _selfcheck() -> None:
    """A synthetic game: the chain telescopes past a stale Timeout row; a truncated feed nulls the last row."""
    wb = [0.5, 0.5, 0.6, 0.8]  # the Timeout row carries the play before's stale board
    wa = [0.55, 0.5, 0.7, 1.0]
    base = {
        "game_id": [1] * 4,
        "game_play_number": [1, 2, 3, 4],
        "status_type_completed": [True] * 4,
        "type.text": ["Rush", "Timeout", "Pass Reception", "Rush"],
        "start.pos_team.id": [10, 20, 20, 10],
        "homeTeamId": [10] * 4,
        "end.homeScore": [0, 0, 0, 7],
        "end.awayScore": [0] * 4,
        "homeFinalScore": [7] * 4,
        "awayFinalScore": [0] * 4,
        "result": [1.0] * 4,
    }
    for sfx in SUFFIXES.values():
        base[f"home_wp_before{sfx}"], base[f"home_wp_after{sfx}"] = wb, wa
    df = pl.DataFrame(base).with_row_index("_row")
    got = with_chain(df)["home_wpa_chain_naive"].to_list()
    assert [round(v, 9) for v in got] == [0.1, 0.0, 0.2, 0.2], got
    assert with_chain(df)["wpa_chain_naive"].round(9).to_list() == [0.1, 0.0, -0.2, 0.2]
    cut = with_chain(df.with_columns(homeFinalScore=pl.lit(14)))["home_wpa_chain_naive"].to_list()
    assert cut[-1] is None and [round(v, 9) for v in cut[:3]] == [0.1, 0.0, 0.2], cut


def main() -> None:
    _selfcheck()
    ap = argparse.ArgumentParser()
    ap.add_argument("pbp_dir", type=Path)
    ap.add_argument("--seasons", type=int, nargs="+", default=[2010, 2014, 2019, 2024, 2025, 2026])
    ap.add_argument("--gap-seasons", type=int, nargs="*", default=[2024, 2025, 2026])
    ap.add_argument("--fails", type=Path, default=None, help="CSV of regular-season games failing (b), naive")
    args = ap.parse_args()
    fails = []
    for y in args.seasons:
        df = load(args.pbp_dir / f"espn_cfb_pbp_play_by_play_{y}.parquet")
        print(f"\n=== {y}: {df.height:,} rows, {df['game_id'].n_unique():,} games")
        for name, sfx in SUFFIXES.items():
            print(f"(a) {name}:", check_a(df, sfx))
        for name, sfx in SUFFIXES.items():
            for kind in ("pub", "chain"):
                g = check_b(df, sfx, kind)
                reg = g.filter(pl.col("season_type") == "regular")
                print(f"(b) {name} {kind} all: {summarize_b(g)}")
                print(f"(b) {name} {kind} regular: {summarize_b(reg)}")
                if name == "naive":
                    bad = reg.filter(pl.col("err").abs() > GAME_TOL)  # regular season only
                    if kind == "pub":
                        resid = bad.select((pl.col("err") - pl.col("end_gap") - pl.col("chain_gap")).abs().max()).item()
                        print(
                            f"    failing={bad.height} end_gap>0.01={bad.filter(pl.col('end_gap').abs() > 0.01).height} "
                            f"chain_gap>0.01={bad.filter(pl.col('chain_gap').abs() > 0.01).height} "
                            f"max|err-end_gap-chain_gap|={resid} by (ot, truncated)={bad.group_by('ot', 'truncated').len().sort('ot', 'truncated').rows()}"
                        )
                    else:
                        cols = ["game_id", "season_type", "max_period", "null_wp_rows", "truncated"]
                        cols += ["final_home", "final_away", "last_end_home", "last_end_away", "err"]
                        print(f"    failing={bad.height}: {bad.select(cols).rows()}")
                    fails.append(bad.with_columns(season=pl.lit(y), kind=pl.lit(kind)))
                    unknown = reg.filter(pl.col("null_rows") > 0)
                    print(f"    games with null-WPA rows: {unknown.height} {unknown['game_id'].to_list()[:10]}")
        real = df.filter(REAL & (pl.col("_at_last") == False) & pl.col("home_wpa_pub_naive").is_not_null())  # noqa: E712
        same = real.filter((pl.col("home_wpa_chain_naive") - pl.col("home_wpa_pub_naive")).abs() <= TOL).height
        print(f"    chain == pub (within {TOL}) on {same:,} of {real.height:,} real non-final rows")
        # where the two differ: the play-to-play gap, offense view (chain - pub)
        gap = real.with_columns(
            g=pl.col("wpa_chain_naive") - pl.col("wpa_naive"),
            kept=pl.col("end.pos_team.id") == pl.col("start.pos_team.id"),
        )
        print(
            "    gap chain-pub by possession kept:",
            gap.group_by("kept")
            .agg(pl.len(), pl.col("g").mean().alias("mean"), pl.col("g").abs().mean().alias("mean_abs"))
            .sort("kept")
            .rows(),
        )
        print(
            "    gap by type, top 6 by sum|gap|:",
            gap.group_by("type.text")
            .agg(pl.len(), pl.col("g").mean().round(4), pl.col("g").abs().sum().round(1).alias("sum_abs"))
            .sort("sum_abs", descending=True)
            .head(6)
            .rows(),
        )
        print("(c)", check_c(df, "wpa_naive", "wpa", by_spread=True))
        print("(c)", check_c(df, "wpa_chain_naive", "wpa_chain"))
        print("(c)", check_c(df, "wpa_chain_naive", "wpa"))
        print("(c)", check_c(df, "wpa_chain_naive", "wpa_naive"))
        if y in args.gap_seasons:
            print_type_gap(type_gap(args.pbp_dir, y), y)
    if args.fails and fails:
        pl.concat(fails, how="diagonal_relaxed").write_csv(args.fails)


if __name__ == "__main__":
    main()
