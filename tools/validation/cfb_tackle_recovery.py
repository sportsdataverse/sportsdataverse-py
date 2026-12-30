"""Hide ESPN's tacklers, recover them from the NCAA feed, and score the answer.

python -m tools.validation.cfb_tackle_recovery RELEASES OUT.csv 2014 2015 ...
RELEASES holds one folder per sportsdataverse-data tag: espn_cfb_pbp, espn_cfb_game_rosters,
espn_cfb_player_box, ncaa_mfb_pbp and cfb_schedules. Exit 1 when a season fails the rule in RULE.

The recovery runs ``_supplement_tackles`` itself. Every rush and reception where ESPN names a tackler by id is
blanked first, so the published credit is an answer the matcher never saw. The box test then runs the same
function on the rows ESPN really left empty and compares player totals with ESPN's box score, before and after.
"""

from __future__ import annotations

import argparse
from collections import Counter
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import polars as pl

from sportsdataverse.cfb.cfb_ncaa_tackles import _ESPN, _NCAA, _key, _supplement_tackles, _unique
from sportsdataverse.cfb.cfb_pbp import _norm_player_name

#: Set before any season was scored; a failing season is left off, the limits are not moved.
RULE = {"min_rows": 1000, "min_division_rows": 500, "max_disagreement": 0.015}
SLOTS = tuple(
    f"{slot}_player_id"
    for slot in (
        "solo_tackle_1",
        "tackle_with_assist_1",
        "assist_tackle_1",
        "assist_tackle_2",
        "tackle_for_loss_1",
        "tackle_for_loss_2",
    )
)
NAMES = tuple(c.replace("_id", "_name") for c in SLOTS)
TEXT = ("text_tackler_1_player_name", "text_tackler_2_player_name")
PLAY_COLUMNS = sorted(_ESPN | {"def_pos_team_id", "start.pos_team.id"}) + [*SLOTS, *NAMES, *TEXT]
Row = dict[str, Any]


def _ids(row: Row) -> frozenset[int]:
    return frozenset(row[c] for c in SLOTS if row[c] is not None)


def _offenses(plays: list[Row], ncaa: list[Row]) -> list[tuple[str | None, int | None] | None]:
    """For each ESPN row the (NCAA offense label, ESPN offense) of its match, or None."""
    lookup = _unique(ncaa, False)
    pairs: list[tuple[str | None, int | None] | None] = [None] * len(plays)
    for key, i in _unique(plays, True).items():
        if key in lookup:
            pairs[i] = (ncaa[lookup[key]]["offense"], plays[i]["start.pos_team.id"])
    return pairs


def _wrong_offense(pairs: list[tuple[str | None, int | None] | None]) -> set[int]:
    """Matches whose NCAA offense is not the team its label stands for in most of the game."""
    votes = Counter(p for p in pairs if p)
    team = {label: max((n, e) for (la, e), n in votes.items() if la == label and e)[1] for label, e in votes if e}
    return {i for i, p in enumerate(pairs) if p and team.get(p[0]) != p[1]}


def _ambiguous(rows: list[Row], espn: bool) -> set[tuple]:
    keys = Counter(k for r in rows if (k := _key(r, espn)) is not None)
    return {k for k, n in keys.items() if n > 1}


def score_game(plays: pl.DataFrame, ncaa: pl.DataFrame, records: list[tuple[str, int, str]], box: list[Row]) -> Row:
    """Blank and recover one game's known tacklers, then supplement its empty rows.

    Returns ``rows`` (one per blanked play: defense, truth, recovered ids, reason flags) and ``added`` (the
    players credited on rows ESPN left empty), with the published credit of each player beside them.
    """
    plays = plays.with_columns(
        pl.col("def_pos_team_id").cast(pl.String).alias("def_pos_team"),
        pl.col(SLOTS).cast(pl.Int64),
        pl.col(*NAMES, *TEXT).cast(pl.String),
    )
    before = plays.to_dicts()
    carry = pl.Series([bool((r["rush"] or r["completion"]) and _ids(r)) for r in before], dtype=pl.Boolean)
    blank = plays.with_columns(pl.when(~carry).then(pl.col(c)).alias(c) for c in (*SLOTS, *NAMES, *TEXT))
    found = _supplement_tackles(blank, ncaa, records, _norm_player_name).to_dicts()
    feed = ncaa.to_dicts()
    wrong = _wrong_offense(_offenses(before, feed))
    repeated = _ambiguous(before, True) | _ambiguous(feed, False)
    side = {r["athlete_id"]: r["team_id"] for r in box}
    rows = [
        {
            "defense": b["def_pos_team_id"],
            "truth": _ids(b),
            "found": (got := _ids(found[i])),
            "ambiguous": _key(b, True) in repeated,
            "wrong_team": bool(got) and (i in wrong or any(side.get(a, team) != team for a in got)),
        }
        for i, b in enumerate(before)
        if carry[i] and (team := b["def_pos_team_id"]) is not None
    ]
    after = _supplement_tackles(plays, ncaa, records, _norm_player_name).to_dicts()
    added = Counter(
        (a, b["def_pos_team_id"]) for b, n in zip(before, after, strict=True) if not _ids(b) for a in _ids(n)
    )
    return {"rows": rows, "added": added, "published": Counter(a for b in before for a in _ids(b))}


def _summary(rows: list[Row]) -> Row:
    got = [r for r in rows if r["found"]]
    exact = sum(r["found"] == r["truth"] for r in got)
    none = sum(not (r["found"] & r["truth"]) for r in got)
    return {
        "blanked": len(rows),
        "recovered": len(got),
        "coverage": len(got) / len(rows) if rows else None,
        "exact": exact,
        "partial": len(got) - exact - none,
        "disagree": none,
        "disagree_rate": none / len(got) if got else None,
        "wrong_team": sum(r["wrong_team"] for r in got),
        "ambiguous_rejected": sum(r["ambiguous"] for r in rows),
    }


def verdict(parts: dict[str, Row], box: Row) -> tuple[str, list[str]]:
    """Apply RULE to a season's parts (``all`` and each division) and its box totals."""
    if parts["all"]["recovered"] < RULE["min_rows"]:
        return "not testable", ["too few recovered rows"]
    reasons = []
    for name, part in parts.items():
        if name != "all" and part["recovered"] < RULE["min_division_rows"]:
            continue
        if part["disagree_rate"] > RULE["max_disagreement"]:
            reasons.append(f"{name}: {part['disagree_rate']:.2%} share nobody")
        if part["wrong_team"]:
            reasons.append(f"{name}: {part['wrong_team']} wrong-team credits")
    if box["players"] and (box["gap_after"] >= box["gap_before"] or box["closer"] <= box["further"]):
        reasons.append("box totals do not move closer")
    if reasons:
        return "fail", reasons
    if box["players"]:
        return "pass", []
    return "not testable", ["the supplement adds nobody" if box["games"] else "ESPN has no defensive box"]


def _box_change(games: list[tuple[Row, dict[int, int]]]) -> Row:
    """How far published tackle totals sit from ESPN's box, for the players a supplement would change."""
    out = {"games": 0, "players": 0, "credits": 0, "closer": 0, "further": 0, "gap_before": 0, "gap_after": 0}
    for game, totals in games:
        if not totals:
            continue
        out["games"] += 1
        for (athlete, _), n in game["added"].items():
            gap = totals.get(athlete, 0) - game["published"][athlete]
            was, now = abs(gap), abs(gap - n)
            out["players"] += 1
            out["credits"] += n
            out["gap_before"] += was
            out["gap_after"] += now
            out["closer"] += now < was
            out["further"] += now > was
    return out


def _records(rosters: list[Row], box: list[Row]) -> list[tuple[str, int, str]]:
    """The roster and box-score identities production passes, in the same shape."""
    named = [(r["full_name"], r["athlete_id"], r["team_id"]) for r in rosters]
    named += [(r["athlete_name"], r["athlete_id"], r["team_id"]) for r in box]
    keyed = ((_norm_player_name(name), athlete, team) for name, athlete, team in named)
    return [(name, int(athlete), str(team)) for name, athlete, team in keyed if name and athlete is not None]


def _by_game(frame: pl.DataFrame, key: str = "game_id") -> dict[int, pl.DataFrame]:
    return {int(k[0]): v for k, v in frame.partition_by(key, as_dict=True).items() if k[0] is not None}


def _season(root: Path, season: int) -> Iterator[tuple[Row, dict[int, int]]]:
    def read(tag: str, stem: str, columns: list[str]) -> pl.DataFrame:
        return pl.read_parquet(root / tag / f"{stem}_{season}.parquet", columns=columns)

    feed = read("ncaa_mfb_pbp", "ncaa_mfb_pbp", sorted(_NCAA | {"offense"})).filter(
        pl.col("espn_game_id").is_not_null()
    )
    ncaa = _by_game(feed, "espn_game_id")
    rosters = _by_game(read("espn_cfb_game_rosters", "game_rosters", ["game_id", "team_id", "athlete_id", "full_name"]))
    path = root / "espn_cfb_player_box" / f"player_box_{season}.parquet"
    columns = ["game_id", "team_id", "athlete_id", "athlete_name", "category"]
    if "totalTackles" in pl.read_parquet_schema(path):
        columns.append("totalTackles")
    boxes = _by_game(pl.read_parquet(path, columns=columns))
    for game, plays in _by_game(read("espn_cfb_pbp", "play_by_play", PLAY_COLUMNS)).items():
        if game not in ncaa or ncaa[game]["contest_id"].n_unique() != 1:
            continue
        box = boxes[game].to_dicts() if game in boxes else []
        names = rosters[game].to_dicts() if game in rosters else []
        totals = {r["athlete_id"]: int(float(v)) for r in box if (v := r.get("totalTackles")) not in (None, "", "--")}
        yield score_game(plays, ncaa[game], _records(names, box), box), totals


def score_season(root: Path, season: int) -> list[Row]:
    """One output row for the season and one per defense division, each with the season's verdict."""
    schedule = pl.read_parquet(root / "cfb_schedules" / f"cfb_schedules_{season}.parquet")
    division: dict[int, str | None] = {}
    for side in ("home", "away"):
        division.update(zip(schedule[f"{side}_id"].cast(pl.Int64), schedule[f"{side}_division"], strict=True))
    games = list(_season(root, season))
    rows = [r for game, _ in games for r in game["rows"]]
    parts = {"all": _summary(rows)}
    for name in ("fbs", "fcs"):
        parts[name] = _summary([r for r in rows if division.get(r["defense"]) == name])
    box = _box_change(games)
    status, reasons = verdict(parts, box)
    return [
        {"season": season, "defense": name, "games": len(games), **part}
        | {f"box_{k}": v if name == "all" else None for k, v in box.items()}
        | {"verdict": status if name == "all" else None, "reasons": "; ".join(reasons) if name == "all" else None}
        for name, part in parts.items()
    ]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("releases", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("seasons", type=int, nargs="+")
    args = parser.parse_args()
    rows: list[Row] = []
    for season in args.seasons:
        rows += score_season(args.releases, season)
        print(rows[-3], flush=True)
    pl.DataFrame(rows, infer_schema_length=None).write_csv(args.output)
    return int(any(r["verdict"] == "fail" for r in rows))


if __name__ == "__main__":
    raise SystemExit(main())
