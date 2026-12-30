"""Weekly report: how often the newest season's plays add up to the official box score. Report only.

Covers the sources with no floor in the weekly cron: NBA.com, WNBA.com, NHL.com, PWHL, NCAA baseball and
ESPN's NFL players. The arithmetic is ``checks/boxscore_parity_sources.py``. Nothing here can fail a run: a
source that cannot be read is a row that says so. Pass marks can be set once a month of reports exists.

Run it by hand (needs ``gh``)::

    python -m tools.validation.box_report --out box_report.json

Download each box-report-* artifact to its own directory. Review the last month
offline (supply one JSON file per week). Missing weeks break the run, as do old
reports without per-stat miss counts. No threshold is inferred automatically::

    python -m tools.validation.box_report --history week*/box_report.json --out trend.json
"""

from __future__ import annotations

import argparse
import csv
from collections import Counter
import hashlib
import json
import logging
import math
import re
import subprocess
import tempfile
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any, Callable, TypedDict

import polars as pl

from tools.validation import box_audit, box_batter_identity, box_capture, box_evidence, box_v3_identity
from tools.validation.checks import boxscore_parity_sources as src

c = pl.col
REPO = "sportsdataverse/sportsdataverse-data"
# The weekly workflow also includes ESPN samples from the basketball parity
# gates. These have detail files but no aggregate trend in SOURCES.
ESPN_BASKETBALL = ("ESPN nba", "ESPN wnba", "ESPN mbb", "ESPN wbb")
_TEAM = ["game_id", "team_id"]
_PLAYER = ["game_id", "team_id", "player_id"]
#: One graded level: our box, the official box, the stats to grade.
Pair = tuple[pl.DataFrame, pl.DataFrame, list[str]]

_V3 = {
    "points": "points",
    "fgm": "field_goals_made",
    "fga": "field_goals_attempted",
    "fg3m": "three_pointers_made",
    "fg3a": "three_pointers_attempted",
    "ftm": "free_throws_made",
    "fta": "free_throws_attempted",
    "oreb": "rebounds_offensive",
    "dreb": "rebounds_defensive",
    "ast": "assists",
    "stl": "steals",
    "blk": "blocks",
    "tov": "turnovers",
    "pf": "fouls_personal",
}


def _v3(plays: pl.DataFrame, team: pl.DataFrame, player: pl.DataFrame) -> dict[str, Pair]:
    ours_team, ours_player = src.stats_v3_box(plays)
    ours_player = box_v3_identity.adjust(plays, player, ours_player)
    stats = [c(v).alias(k) for k, v in _V3.items()]
    played = ~c("minutes").fill_null("").is_in(["", "0:00", "00:00"])
    official_team = team.select(*_TEAM, *stats)
    official_player = player.filter(played).select(*_TEAM, player_id="person_id", *stats)
    return {"team": (ours_team, official_team, list(_V3)), "player": (ours_player, official_player, list(_V3))}


def _nhl(plays: pl.DataFrame, team: pl.DataFrame, player: pl.DataFrame) -> dict[str, Pair]:
    ours_team, ours_player = src.nhl_box(plays)
    team, player = (f.drop("team_id").rename({"team_abbrev": "team_id"}) for f in (team, player))
    return {
        "team": (ours_team, team, [s for s in src.NHL_SKATER if s != "assists"]),
        "player": (ours_player, player, src.NHL_SKATER),
    }


def _pwhl(plays: pl.DataFrame, team: pl.DataFrame, player: pl.DataFrame) -> dict[str, Pair]:
    ours_team, ours_player = src.pwhl_box(plays)
    return {
        "team": (
            ours_team,
            team.rename({"assist_count": "assists"}),
            [s for s in src.PWHL_SKATER if s != "blocked_shots"],
        ),
        "player": (ours_player, player.with_columns(c("player_id").cast(pl.Int64)), src.PWHL_SKATER),
    }


def _baseball_school_names() -> frozenset[str]:
    """Use the hoopR spellings only where the baseball crosswalk independently agrees.

    NCAA baseball school 474, ESPN baseball 184. Basketball IDs are never
    baseball join keys. Fail closed if the dictionary becomes ambiguous.
    """
    path = Path(__file__).resolve().parents[2] / "sportsdataverse/mbb/data/mbb_team_names.csv"
    verified = frozenset({"LSU New Orleans", "New Orleans"})
    try:
        with path.open(encoding="utf-8-sig", newline="") as f:
            reader = csv.DictReader(f, strict=True)
            fields = reader.fieldnames or []
            if len(fields) != len(set(fields)):
                raise csv.Error("duplicate dictionary fields")
            rows = []
            for row in reader:
                if None in row or None in row.values():
                    raise csv.Error("malformed school record")
                if any(value.strip() in verified for value in row.values()):
                    rows.append(frozenset((row["kp_team"], row["ncaa_team"])))
        if rows == [verified]:
            return verified
    except (OSError, KeyError, UnicodeError, csv.Error):
        pass
    logging.getLogger(__name__).warning("Missing or ambiguous hoopR dictionary entry, using exact baseball keys")
    return frozenset()


def _align_baseball(ours: pl.DataFrame, players: pl.DataFrame, box: pl.DataFrame) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Align a confirmed alias only across complete two-team games with the same opponent."""
    aliases = _baseball_school_names()
    if not aliases:
        return ours, players

    def sides(frame: pl.DataFrame) -> dict:
        games: dict = {}
        for game, team in frame.select(_TEAM).iter_rows():
            games.setdefault(game, []).append(team)
        return games

    official = sides(box)
    changes = []
    for game, teams in sides(ours).items():
        other = official.get(game, [])
        if (
            not game
            or not str(game).strip()
            or len(teams) != 2
            or len(other) != 2
            or not all(t and t.strip() for t in teams + other)
        ):
            continue
        old, new = set(teams), set(other)
        if len(old) == len(new) == 2 and (old ^ new) == aliases:
            changes.append((game, next(iter(old - new)), next(iter(new - old))))
    if not changes:
        return ours, players
    mapping = pl.DataFrame(
        changes,
        schema={"game_id": ours.schema["game_id"], "team_id": pl.String, "_official_team": pl.String},
        orient="row",
    )

    def align(frame: pl.DataFrame) -> pl.DataFrame:
        return (
            frame.join(mapping, on=_TEAM, how="left", validate="m:1", maintain_order="left")
            .with_columns(team_id=pl.coalesce("_official_team", "team_id"))
            .drop("_official_team")
        )

    return align(ours), align(players)


def _college_baseball(plays: pl.DataFrame, stats: pl.DataFrame) -> dict[str, Pair]:
    if "team" in stats.columns:
        # An opponent outside the NCAA has a name but no id, and a null never joins.
        stats = stats.with_columns(team_id=pl.coalesce("team_id", "team"))
    ours_team, ours_player = src.ncaa_baseball_box(plays)
    team, player = src.ncaa_baseball_official_box(stats)
    original = ours_team.select(_TEAM)
    ours_team, ours_player = _align_baseball(ours_team, ours_player, team)
    # _align_baseball preserves team order. Use the same proven aliases for
    # batter tokens, without copying the season's full play descriptions.
    tokens = plays.select("contest_id", "batting", "batter", "scoring_runners")
    aliases = original.with_columns(school=ours_team["team_id"]).filter(c("team_id") != c("school"))
    if not aliases.is_empty():
        tokens = (
            tokens.join(aliases, left_on=["contest_id", "batting"], right_on=_TEAM, how="left", validate="m:1")
            .with_columns(batting=pl.coalesce("school", "batting"))
            .drop("school")
        )
    ours_player = src.align_ncaa_suffixes(tokens, stats, ours_player, player)
    ours_player = box_batter_identity.align(tokens, stats, ours_player, player)
    names = list(src.NCAA_BATTING)
    return {"team": (ours_team, team, names), "player": (ours_player, player, names)}


def _nfl(plays: pl.DataFrame, box: pl.DataFrame, *, raw: bool = False) -> dict[str, Pair]:
    _, ours = src.espn_nfl_box(plays)

    def part(i: int) -> pl.Expr:
        name = "completions/passingAttempts"
        if box.schema.get(name) != pl.String:
            return pl.lit(None, dtype=pl.Int64)
        parts = c(name).str.split("/")
        pair = [parts.list.get(j, null_on_oob=True).str.strip_chars().cast(pl.Int64, strict=False) for j in (0, 1)]
        valid = (parts.list.len() == 2) & (pair[0] >= 0) & (pair[0] <= pair[1])
        return pl.when(valid).then(pair[i])

    def field(name: str, *, yards: bool = False) -> pl.Expr:
        # An absent field on a reported line is unknown. Preserve malformed text
        # in the optional diagnostic before the report's strict cast.
        if name not in box:
            return pl.lit(None, dtype=pl.Int64)
        value = src._nfl_whole(box, name)
        if box.schema[name] == pl.String:
            return c(name) if yards else pl.when(value < 0).then(None).otherwise(c(name))
        return value if yards else pl.when(value >= 0).then(value)

    groups: dict[str, dict[str, pl.Expr]] = {
        "passing": {
            "completions": part(0),
            "pass_attempts": part(1),
            "pass_yards": field("passingYards", yards=True),
            "pass_tds": field("passingTouchdowns"),
            "interceptions": field("interceptions"),
        },
        "rushing": {
            "carries": field("rushingAttempts"),
            "rush_yards": field("rushingYards", yards=True),
            "rush_tds": field("rushingTouchdowns"),
        },
        "receiving": {
            "receptions": field("receptions"),
            "rec_yards": field("receivingYards", yards=True),
            "targets": field("receivingTargets"),
        },
    }
    official: pl.DataFrame | None = None
    for group, cols in groups.items():
        rows = box.filter((c("category") == group) & c("athlete_id").is_not_null()).select(
            *_TEAM, player_id="athlete_id", **{k: v if raw else v.cast(pl.Int64) for k, v in cols.items()}
        )
        # Distinguish an absent category from a partially reported player line.
        rows = rows.with_columns(**{f"_reported_{s}": pl.lit(True) for s in cols})
        official = rows if official is None else official.join(rows, on=_PLAYER, how="full", coalesce=True)
    assert official is not None
    return {"player": (ours, official, src.ESPN_NFL)}


#: Name -> (release tags, plays first; the function that lines our box up with the official one).
SOURCES: dict[str, tuple[list[str], Callable[..., dict[str, Pair]]]] = {
    "NBA.com": (["nba_stats_pbp", "nba_stats_team_boxscores", "nba_stats_player_boxscores"], _v3),
    "WNBA.com": (["wnba_stats_pbp", "wnba_stats_team_boxscores", "wnba_stats_player_boxscores"], _v3),
    "NHL.com": (["nhl_pbp_full", "nhl_team_boxscores", "nhl_skater_boxscores"], _nhl),
    "PWHL": (["pwhl_pbp", "pwhl_team_boxscores", "pwhl_skater_boxscores"], _pwhl),
    "NCAA baseball": (["ncaa_baseball_pbp", "ncaa_baseball_player_stats"], _college_baseball),
    "ESPN NFL players": (["espn_nfl_pbp", "espn_nfl_player_box"], _nfl),
}


def credit_rules(name: str) -> str:
    """Start a fresh comparison window only for sources whose identity rules changed."""
    if name in ("NBA.com", "WNBA.com"):
        return "v3-passer-identity-v2"
    if name == "NCAA baseball":
        return "clipped-batter-identity-v2"
    return "partial-credits-v1"


def _misses(ours: pl.DataFrame, official: pl.DataFrame, key: list[str], rates: pl.DataFrame) -> dict[str, Any]:
    """Save one reproducible example for the most frequent difference, with compare's zero rule."""
    counts = {r["stat"]: r["n"] - r["exact"] for r in rates.iter_rows(named=True) if r["n"] > r["exact"]}
    if not counts:
        return {"misses": {}, "example": None}
    stat = min(counts, key=lambda s: (-counts[s], s))
    examples = src.misses(ours, official, key, [stat]).select(*key, "official", rebuilt=c("ours"))
    example = examples.sort(key).row(0, named=True)
    matched = ours.filter(pl.all_horizontal([c(col) == example[col] for col in key]))
    kind = "missing rebuilt row" if matched.is_empty() else "different value"
    return {"example_kind": kind, "misses": counts, "example": {"stat": stat, **example}}


def _coverage(ours: pl.DataFrame, official: pl.DataFrame, key: list[str], stats: list[str]) -> dict[str, int]:
    """Keep sparse zero credits distinct from actual measurements in the weekly table."""
    values = [c(s).cast(pl.Int64).alias(f"{s}_box") for s in stats]
    paired = ours.select(*key, *stats, _plays=pl.lit(True)).join(
        official.select(*key, *values, _box=pl.lit(True)), on=key, how="full", coalesce=True, validate="1:1"
    )
    # A missing row can be normal for a player with no credited events. A null in an
    # existing row is different: a zero match there may mask a broken statistic.
    present = c("_plays").is_not_null()
    return paired.select(
        official_only_rows=c("_plays").null_count(),
        rebuilt_only_rows=c("_box").null_count(),
        ours_only=pl.sum_horizontal(
            [(c(s).cast(pl.Int64).fill_null(0) != 0) & c(f"{s}_box").is_null() for s in stats]
        ).sum(),
        missing_rebuilt_values=pl.sum_horizontal(
            [present & c(s).is_null() & c(f"{s}_box").is_not_null() for s in stats]
        ).sum(),
        unobserved_zero_matches=pl.sum_horizontal([c(s).is_null() & (c(f"{s}_box") == 0) for s in stats]).sum(),
    ).row(0, named=True)


def _key_problem(ours: pl.DataFrame, box: pl.DataFrame, key: list[str]) -> str | None:
    for field in key:
        if field not in ours or field not in box:
            return f"missing key column {field}"
        if ours.schema[field] != box.schema[field]:
            return f"mismatched key type for {field}"
    for frame in (ours, box):
        try:
            bad = box_audit._bad_key(key, frame)
        except TypeError:
            return "invalid box key type"
        if frame.select(bad.any()).item():
            return "missing or blank box key"
    return None


def _stat_problem(ours: pl.DataFrame, official: pl.DataFrame, key: list[str], stats: list[str]) -> str | None:
    """Reject lossy count conversions before zero filling or dropping repeated rows."""
    if not stats or any(not isinstance(s, str) or not s.strip() for s in stats):
        return "missing statistic names"
    if len(stats) != len(set(stats)) or set(stats) & set(key):
        return "repeated or overlapping statistic names"
    for side, frame in (("rebuilt", ours), ("official", official)):
        invalid = []
        for stat in stats:
            if stat not in frame:
                return f"missing {side} statistic {stat}"
            try:
                number = box_audit._number(stat, frame.schema[stat])
            except TypeError:
                return f"invalid {side} statistic type for {stat}"
            invalid.append((c(stat).is_not_null() & number.is_null()).sum().alias(stat))
        for stat, count in frame.select(invalid).row(0, named=True).items():
            if count:
                return f"{count} invalid whole number(s) in {side} statistic {stat}"
    return None


def grade(pairs: dict[str, Pair]) -> dict[str, Any]:
    """Rate each level over the games both sides have: a game not published yet on one side is not a miss.

    Args:
        pairs: Level name ("team", "player") to our box, the official box and the stats.

    Returns:
        Per level: ``games`` graded; ``games_without_plays`` and ``games_without_box``, the games only one side
        has; ``repeated_rows``, official rows for a key already seen (the last one is graded); ``ours_only``, numbers
        other than 0 for which the official box has no row or no value; ``stats_without_numbers``, stats it never
        fills; ``exact_pct`` over every number and ``nonzero_exact_pct`` without those that are 0 on both sides, the
        honest rate for a stat most players have 0 of; and ``stats``, the same per stat. A level that cannot be
        rated has ``error`` and the counts only.
    """
    out: dict[str, Any] = {}
    cohorts = {}
    for level, (ours, official, stats) in pairs.items():
        key = _TEAM if level == "team" else _PLAYER
        if problem := _key_problem(ours, official, key) or _stat_problem(ours, official, key, stats):
            out[level] = {"error": problem, "games": 0}
            continue
        held, wanted = set(ours["game_id"].unique()), set(official["game_id"].unique())
        cohorts[level] = held & wanted
        shared = c("game_id").is_in(list(cohorts[level]))
        ours, both = ours.filter(shared), official.filter(shared)
        graded = both.unique(key, keep="last", maintain_order=True)
        gaps: dict[str, Any] = {
            "games": len(held & wanted),
            "games_without_plays": len(wanted - held),
            "games_without_box": len(held - wanted),
            "repeated_rows": both.height - graded.height,
            "ours_only": 0,
        }
        if graded.is_empty():
            out[level] = {"error": "no game is on both sides", **gaps}
            continue
        if ours.select(key).is_duplicated().any():
            out[level] = {"error": "repeated rebuilt box key", **gaps}
            continue
        conflicts = 0
        if gaps["repeated_rows"]:
            versions = both.select(*key, *stats).unique()
            conflicts = versions.group_by(key).len().filter(c("len") > 1).height
        gaps["conflicting_keys"] = conflicts
        rates = src.compare(ours, graded, key, stats)
        gaps.update(_coverage(ours, graded, key, stats))
        if rates.is_empty():
            out[level] = {"error": "the official box has no numbers", **gaps}
            continue
        nonzero = rates.filter(c("nonzero_n") > 0)
        out[level] = {
            **gaps,
            **_misses(ours, graded, key, rates),
            "stats_without_numbers": [s for s in stats if s not in set(rates["stat"])],
            "exact_pct": 100.0 * rates["exact"].sum() / rates["n"].sum(),
            "nonzero_exact_pct": (nonzero["nonzero_exact_pct"] * nonzero["nonzero_n"]).sum()
            / nonzero["nonzero_n"].sum()
            if nonzero.height
            else None,
            "stats": {
                r["stat"]: {k: r[k] for k in ("n", "exact_pct", "nonzero_n", "nonzero_exact_pct")}
                for r in rates.iter_rows(named=True)
            },
        }
    if "team" in cohorts and "player" in cohorts:
        for level, other in (("team", "player"), ("player", "team")):
            out[level]["games_only_at_level"] = sorted(cohorts[level] - cohorts[other])
    return out


def _gh(*args: str) -> str:
    return subprocess.run(["gh", *args], check=True, capture_output=True, encoding="utf-8", timeout=300).stdout


def newest_season(assets: list[list[str]]) -> tuple[int, list[str], int]:
    """The newest season every release has, its file in each, and the newest season any release has.

    Args:
        assets: Asset names of each release.

    Returns:
        The season, one file name per release, and the newest season of any: later than the first when a
        release has stopped.

    Raises:
        FileNotFoundError: If no season is in all of them.
        ValueError: If the newest common season has ambiguous file names.
    """
    found: list[dict[int, list[str]]] = []
    for names in assets:
        seasons: dict[int, list[str]] = {}
        for name in names:
            match = re.search(r"_([0-9]{4})\.parquet$", name)
            if match:
                seasons.setdefault(int(match[1]), []).append(name)
        found.append(seasons)
    shared = set.intersection(*(set(f) for f in found)) if found else set()
    if not shared:
        raise FileNotFoundError("no season is in every release")
    season = max(shared)
    if any(len(f[season]) != 1 for f in found):
        raise ValueError(f"ambiguous assets for {season}")
    return season, [f[season][0] for f in found], max(max(f) for f in found)


def valid_asset_metadata(size: object, digest: object) -> bool:
    """Apply the same byte and digest requirements during download and historical review."""
    return (
        type(size) is int
        and size > 0
        and isinstance(digest, str)
        and re.fullmatch(r"sha256:[0-9a-f]{64}", digest) is not None
    )


def _checked_asset(tag: str, asset: dict, folder: Path) -> pl.DataFrame:
    """Require exact byte evidence before parsing the asset selected by the release listing."""
    name, size, digest = asset["name"], asset.get("size"), asset.get("digest")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*_[0-9]{4}\.parquet", name):
        raise ValueError(f"unsafe asset name for {tag}")
    if not valid_asset_metadata(size, digest):
        raise ValueError(f"missing size or SHA-256 for {tag}/{name}")
    path = folder / tag / name
    _gh("release", "download", tag, "-R", REPO, "-p", name, "-D", str(path.parent), "--clobber")
    with path.open("rb") as stream:
        hasher = hashlib.sha256()
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            hasher.update(block)
        if stream.tell() != size or "sha256:" + hasher.hexdigest() != digest:
            raise ValueError(f"release changed or download incomplete for {tag}/{name}")
        stream.seek(0)
        frame = pl.read_parquet(stream)
    if frame.is_empty():
        raise ValueError(f"empty release asset for {tag}/{name}")
    return frame


class AssetReceipt(TypedDict):
    tag: str
    name: str
    size: int
    digest: str
    rows: int


@dataclass(frozen=True, kw_only=True)
class SourceBatch:
    """Only the receipts, never the frames, enter the report."""

    season: int
    newest: int
    frames: list[pl.DataFrame]
    inputs: list[AssetReceipt]


def _load(tags: list[str], folder: Path) -> SourceBatch:
    listings = [json.loads(_gh("release", "view", tag, "-R", REPO, "--json", "assets"))["assets"] for tag in tags]
    season, files, newest = newest_season([[item["name"] for item in listing] for listing in listings])
    frames = []
    inputs: list[AssetReceipt] = []
    for tag, name, listing in zip(tags, files, listings, strict=True):
        item = next(a for a in listing if a["name"] == name)
        frame = _checked_asset(tag, item, folder)
        frames.append(frame)
        inputs.append(AssetReceipt(tag=tag, name=name, size=item["size"], digest=item["digest"], rows=frame.height))
    return SourceBatch(season=season, frames=frames, newest=newest, inputs=inputs)


_GAPS = {
    "games_without_plays": "games without plays",
    "games_without_box": "games without a box",
    "repeated_rows": "repeated official rows",
    "ours_only": "numbers only in our box",
}


def _pct(value: float, digits: int) -> str:
    """Rounded down, so only a rate with no miss reads 100."""
    return f"{math.floor(value * 10**digits + 1e-6) / 10**digits:.{digits}f}%"


def markdown(report: dict[str, Any]) -> str:
    """The report as one table: a row per source and level, with its weakest stat and what could not be graded.

    The rates leave out numbers that are 0 on both sides: those match by themselves and hide a stat that is
    never right.

    Args:
        report: What :func:`main` writes.

    Returns:
        GitHub markdown.
    """
    lines = [
        f"### Box scores rebuilt from the plays, {report['date']} (report only)",
        "",
        "Share of the numbers that are equal in both boxes, leaving out those that are 0 in both.",
        "",
        "| Source | Season | Level | Games | Exact | Weakest stat | Not graded |",
        "|---|---|---|---|---|---|---|",
    ]
    notes = []
    evidence = []
    for name, r in report["sources"].items():
        if "error" in r:
            lines.append(f"| {name} | | | | | | {r['error']} |")
            continue
        if r.get("capture", {}).get("status") == "unavailable":
            notes.append(f"- {name} game capture unavailable. Keep the original inputs for replay.")
        for level, g in r["levels"].items():
            gaps = [f"{words}: {g[k]:,}" for k, words in _GAPS.items() if g.get(k)]
            findings = {
                "conflicting official keys": g.get("conflicting_keys"),
                "games only at this level": len(g.get("games_only_at_level", [])),
                "official-only rows": g.get("official_only_rows"),
                "rebuilt-only rows": g.get("rebuilt_only_rows"),
                "missing values in rebuilt rows": g.get("missing_rebuilt_values"),
                "zero matches without a rebuilt value": g.get("unobserved_zero_matches"),
            }
            if "evidence" in g:
                evidence.append(f"- {name} ({level}), {box_evidence.summary(g)}")
            if details := [f"{label}: {n:,}" for label, n in findings.items() if n]:
                notes.append(f"- {name} ({level}) — " + ", ".join(details))
            if "error" in g:
                said = ", ".join([g["error"], *gaps])
                lines.append(f"| {name} | {r['season']} | {level} | {g['games']:,} | | | {said} |")
                continue
            rated = {s: v["nonzero_exact_pct"] for s, v in g["stats"].items() if v["nonzero_n"]}
            low = min(rated, key=rated.__getitem__) if rated else None
            if g["stats_without_numbers"]:
                gaps.append(f"no official numbers: {', '.join(g['stats_without_numbers'])}")
            if r.get("newest", r["season"]) > r["season"]:
                gaps.append(f"{r['newest']} is not in every release")
            exact = _pct(g["nonzero_exact_pct"], 2) if rated else "all 0"
            weakest = f"{low} {_pct(rated[low], 1)}" if low else ""
            lines.append(
                f"| {name} | {r['season']} | {level} | {g['games']:,} | {exact} | {weakest} | {', '.join(gaps)} |"
            )
    if evidence:
        lines.extend(["", "Game evidence for selected discrepancies (review clues only)", "", *evidence])
    if notes:
        lines.extend(["", "Coverage details for shared games (sparse credits can be legitimate)", "", *notes])
    return "\n".join(lines) + "\n"


def _write(report: dict[str, Any], out: Path) -> None:
    """Write the JSON and, beside it, the table. Each file is swapped in whole: a stopped run leaves no half file."""
    for path, text in ((out, json.dumps(report, indent=1)), (out.with_suffix(".md"), markdown(report))):
        part = path.with_name(path.name + ".part")
        part.write_text(text, encoding="utf-8")
        part.replace(path)


def _comparable_counts(levels):
    """Require the same games at each level and meaningful per-stat denominators."""
    games = None
    for row in levels.values():
        if row.get("games_only_at_level"):
            return False
        count = row.get("games")
        if type(count) is not int or count <= 0 or (games is not None and games != count):
            return False
        games = count
        for metric in (row.get("stats") or {}).values():
            total, nonzero = metric.get("n"), metric.get("nonzero_n")
            if type(total) is not int or type(nonzero) is not int or not 0 < nonzero <= total:
                return False
    return games is not None


def trend(paths: list[Path]) -> dict[str, Any]:
    """Keep errors visible and count only consecutive, comparable weekly observations.

    The report ranks observed misses, not unique missed games. A new season,
    incomplete report, missing week or changed set of stats starts a new run.
    Four weeks permit a stability review, never an automatic floor.
    """
    reports: dict[date, dict] = {}
    for path in paths:
        report = json.loads(path.read_bytes())
        day = date.fromisoformat(report["date"])
        if day in reports:
            raise ValueError(f"Multiple reports dated {day}")
        reports[day] = report
    result = {}
    for name in SOURCES:
        observations = []
        weeks = 0
        last = None
        signature = None
        misses: Counter[str] = Counter()
        for day, report in sorted(reports.items()):
            source = report["sources"].get(name, {"error": "missing source"})
            levels = source.get("levels", {})
            observation: dict[str, Any] = {
                "date": day.isoformat(),
                "season": source.get("season"),
                "complete": report["complete"],
            }
            if "credit_rules" in source:
                observation["credit_rules"] = source["credit_rules"]
            if "runner_attribution" in source:
                observation["runner_attribution"] = source["runner_attribution"]
            observation["levels"] = {
                k: {
                    col: v.get(col)
                    for col in (
                        "games",
                        "games_without_box",
                        "ours_only",
                        "repeated_rows",
                        "conflicting_keys",
                        "games_only_at_level",
                        "official_only_rows",
                        "rebuilt_only_rows",
                        "missing_rebuilt_values",
                        "unobserved_zero_matches",
                        "stats",
                        "example_kind",
                        "evidence",
                        "stats_without_numbers",
                        "games_without_plays",
                        "nonzero_exact_pct",
                        "misses",
                        "example",
                        "error",
                    )
                }
                for k, v in levels.items()
            }
            if "error" in source:
                observation["error"] = source["error"]
            observations.append(observation)
            # Compare denominators on paired team/player reports only.
            observation["comparable_counts"] = "team" not in levels or _comparable_counts(levels)
            valid = (
                observation["comparable_counts"]
                and report["complete"]
                and not source.get("error")
                and source.get("season") is not None
                and source["season"] == source.get("newest")
                and set(levels) == ({"player"} if name == "ESPN NFL players" else {"player", "team"})
                and all(
                    not v.get("error")
                    and not v.get("games_only_at_level")
                    and not v.get("conflicting_keys")
                    and not v.get("missing_rebuilt_values")
                    and v.get("games")
                    and v.get("stats")
                    and v.get("nonzero_exact_pct") is not None
                    and "misses" in v
                    for v in levels.values()
                )
            )
            current = (
                source.get("season"),
                source.get("school_labels"),
                source.get("runner_attribution"),
                source.get("credit_rules"),
                {k: sorted(v.get("stats", {})) for k, v in levels.items()},
                # Do not join older windows to weeks that measured key and value coverage.
                {k: "conflicting_keys" in v for k, v in levels.items()},
            )
            if not valid or current != signature or last is None or (day - last).days != 7:
                weeks = 0
                misses.clear()
            if valid:
                weeks += 1
                for level, v in levels.items():
                    misses.update({f"{level}.{stat}": count for stat, count in v["misses"].items()})
            last, signature = day, current
        result[name] = {
            "reports": observations,
            "comparable_weeks": weeks,
            "review_eligible": weeks >= 4,
            "frequent_misses": dict(misses.most_common(5)),
        }
    return result


def main(argv: list[str] | None = None) -> int:
    """Grade every source and print the table. Always returns 0.

    The JSON and the table (same name, ``.md``) are rewritten after each source. A source the run was stopped
    before says so, and ``complete`` stays false until the last one is done.
    """
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--out", type=Path, required=True, help="where to write the JSON report")
    parser.add_argument(
        "--history", type=Path, nargs="+", help="Summarize weekly report files offline instead of downloading"
    )
    parser.add_argument("--capture-dir", type=Path, help="Preserve exact game slices for selected examples")
    parser.add_argument("--audit-dir", type=Path, help="Write separate team and player discrepancies before grading")
    args = parser.parse_args(argv)
    if args.history:
        if args.out.resolve() in {p.resolve() for p in args.history}:
            parser.error("use a separate output file")
        summary = trend(args.history)
        for row in summary.values():
            row["aggregate_window_complete"] = row["review_eligible"]
            row["review_eligible"] = False
            row["evidence"] = "aggregate only"
        args.out.write_text(json.dumps(summary, indent=2, allow_nan=False) + "\n", encoding="utf8")
        return 0
    waiting = {name: {"error": "not reached before the run stopped"} for name in SOURCES}
    report: dict[str, Any] = {"date": date.today().isoformat(), "complete": False, "sources": waiting}
    if args.audit_dir:
        # Bind the historical verifier to the same checks as the producing job.
        report["detail_format"] = "sha256"
    _write(report, args.out)
    if args.audit_dir:
        for name in SOURCES:
            box_audit.start_source(args.audit_dir, name)
    for name, (tags, build) in SOURCES.items():
        try:
            with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as folder:
                batch = _load(tags, Path(folder))
                frames = batch.frames
                pairs = _nfl(*frames, raw=True) if build is _nfl and args.audit_dir else build(*frames)
                if args.audit_dir:
                    for level, (ours, box, stats) in pairs.items():
                        with box_audit.optional_detail(name, level):
                            if build is _nfl:
                                # The rate excludes anonymous lines. Keep their identities in the audit.
                                anonymous = (
                                    frames[1]
                                    .filter(
                                        c("category").is_in(["passing", "receiving", "rushing"])
                                        & c("athlete_id").is_null()
                                    )
                                    .select(*_TEAM, player_id="athlete_id")
                                )
                                box = pl.concat([box, anonymous], how="diagonal")
                            box_audit.review(args.audit_dir, name, level, ours, box, stats, sparse=build is _nfl)
                    if build is _nfl:
                        # Keep strict grading independent of the raw-value diagnostics.
                        ours, official, stats = pairs["player"]
                        pairs["player"] = (ours, official.with_columns(c(stats).cast(pl.Int64)), stats)
                report["sources"][name] = {
                    "season": batch.season,
                    "newest": batch.newest,
                    "inputs": batch.inputs,
                    "credit_rules": credit_rules(name),
                    "levels": grade(pairs),
                }
                box_evidence.attach(name, frames, pairs, report["sources"][name]["levels"])
        except (Exception, pl.exceptions.PanicException) as e:  # noqa: BLE001 -- one bad source must not hide the others
            said = str(getattr(e, "stderr", None) or e).strip().splitlines()
            report["sources"][name] = {
                "error": f"{type(e).__name__}: {said[0] if said else ''}"[:200].replace("|", "/")
            }
        if build is _college_baseball and "levels" in report["sources"][name]:
            report["sources"][name]["runner_attribution"] = "secondary-clauses-v2-suffixes"
            report["sources"][name]["school_labels"] = sorted(_baseball_school_names())
        source = report["sources"][name]
        if args.capture_dir and "levels" in source:
            try:
                source["capture"] = box_capture.capture(args.capture_dir, name, frames, source)
            except (Exception, pl.exceptions.PanicException) as exc:  # noqa: BLE001 -- optional archive
                source["capture"] = {"status": "unavailable", "reason": type(exc).__name__}
        report["complete"] = name == list(SOURCES)[-1]
        _write(report, args.out)
    print(markdown(report))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
