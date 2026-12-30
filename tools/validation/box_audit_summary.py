"""Annotate the scheduled job, including any levels lost to download or validation failure."""

from __future__ import annotations

import argparse
from decimal import Decimal
import hashlib
import io
import json
import os
import re
import zipfile
import zlib
from pathlib import Path
from typing import Any

import polars as pl

from tools.validation.box_audit import verified_detail
from tools.validation.box_history import _inventory
from tools.validation.box_report import ESPN_BASKETBALL, SOURCES


def _unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate summary field")
    return result


def _impact(rows: pl.DataFrame) -> dict[str, int]:
    """One game can generate many discrepancies. Null or blank identities are never a game."""
    key = pl.col("game_id")
    valid = key.is_not_null()
    if rows.schema["game_id"] == pl.String:
        valid &= key.str.strip_chars() != ""
    games = rows.filter(valid)
    missing = games.filter(pl.col("kind").is_in(["missing_official_row", "missing_rebuilt_row"]))
    measured = games.filter(pl.col("kind") == "difference")
    return {
        "games": games["game_id"].n_unique(),
        "unidentified": rows.height - games.height,
        "missing_rows": missing["game_id"].n_unique(),
        "different_values": measured["game_id"].n_unique(),
        "max_findings": max(games.group_by("game_id").len()["len"].to_list(), default=0),
    }


def _movement(rows: pl.DataFrame) -> dict[str, dict[str, int]]:
    """Group exact differences by stat. Never sum unlike quantities or substitute missing values."""
    result: dict[str, dict[str, int]] = {}
    differences = rows.filter(pl.col("kind") == "difference").select("stat", "official", "rebuilt")
    for stat, official, rebuilt in differences.iter_rows():
        # verified_detail has already checked that these are finite whole counts.
        gap = int(Decimal(rebuilt)) - int(Decimal(official))
        item = result.setdefault(stat, dict(above=0, below=0, net=0, absolute=0, largest=0))
        item["above" if gap > 0 else "below"] += 1
        item["net"] += gap
        item["absolute"] += abs(gap)
        item["largest"] = max(item["largest"], abs(gap))
    return result


def _differences(source: str, level: str, movement: dict[str, dict[str, int]]) -> list[str]:
    lines = []
    for stat, values in sorted(movement.items(), key=lambda pair: (-pair[1]["absolute"], pair[0]))[:5]:
        # Do not include arbitrary text from a release in workflow markdown.
        label = stat if re.fullmatch(r"[a-zA-Z0-9_]{1,64}", stat) else "(see details)"
        lines.append(f"| {source} | {level} | {label} | " + " | ".join(f"{v:,}" for v in values.values()) + " |")
    return lines


def _offsets(rows: pl.DataFrame) -> dict[str, int]:
    """Locate opposing player differences on the same side, never infer a corrected attribution."""
    if "player_id" not in rows:
        return {}
    groups: dict[tuple, list[int]] = {}
    measured = rows.filter(pl.col("kind") == "difference")
    if measured.select("game_id", "team_id", "player_id", "stat").is_duplicated().any():
        raise ValueError("repeated player measurement")
    for game, team, stat, official, rebuilt in measured.select(
        "game_id", "team_id", "stat", "official", "rebuilt"
    ).iter_rows():
        gap = int(Decimal(rebuilt)) - int(Decimal(official))
        groups.setdefault((game, team, stat), []).append(gap)
    opposed = {key: values for key, values in groups.items() if min(values) < 0 < max(values)}
    return dict(
        games=len({key[0] for key in opposed}),
        sides=len({key[:2] for key in opposed}),
        fully_offset=sum(sum(v) == 0 for v in opposed.values()),
        partially_offset=sum(sum(v) != 0 for v in opposed.values()),
        player_differences=sum(map(len, opposed.values())),
    )


def _cases(rows: pl.DataFrame) -> dict[str, dict[str, dict]]:
    """One witness per direction and stat. Keep source keys verbatim in JSON only."""
    result: dict[str, dict[str, dict]] = {}
    keys = ["game_id", "team_id"]
    if "player_id" in rows:
        keys.append("player_id")
    measured = rows.filter(pl.col("kind") == "difference")
    if measured.select(*keys, "stat").is_duplicated().any():
        raise ValueError("duplicate measurement")
    for row in measured.sort(keys).iter_rows(named=True):
        left, right = int(Decimal(row["official"])), int(Decimal(row["rebuilt"]))
        delta = right - left
        direction = "above" if delta > 0 else "below"
        case = result.setdefault(row["stat"], {})
        # Sorting by all identity fields makes ties independent of parquet order.
        if direction not in case or abs(delta) > abs(case[direction]["gap"]):
            case[direction] = {**{key: str(row[key]) for key in keys}, "official": left, "rebuilt": right, "gap": delta}
    return result


def _coverage(rows: pl.DataFrame) -> dict:
    """Locate key loss within sides. Neither count is evidence for a particular replacement."""
    missing = rows.filter(pl.col("kind").is_in(["missing_official_row", "missing_rebuilt_row"]))
    keys = ["game_id", "team_id"]
    if "player_id" in rows:
        keys.append("player_id")
    if missing.select(keys).is_duplicated().any():
        raise ValueError("repeated missing identity")
    sides: dict[tuple, dict] = {}
    measured = set(rows.filter(pl.col("kind") == "difference").select("game_id", "team_id").iter_rows())
    for game, team, kind in missing.select("game_id", "team_id", "kind").iter_rows():
        side = sides.setdefault(
            (game, team),
            dict(
                game_id=str(game),
                team_id=str(team),
                official_only=0,
                rebuilt_only=0,
                also_measured=(game, team) in measured,
            ),
        )
        side["official_only" if kind == "missing_rebuilt_row" else "rebuilt_only"] += 1
    ordered = sorted(
        sides.values(), key=lambda v: (-v["official_only"] - v["rebuilt_only"], v["game_id"], v["team_id"])
    )
    return dict(
        affected_sides=len(ordered),
        both_directions=sum(min(v["official_only"], v["rebuilt_only"]) > 0 for v in ordered),
        balanced=sum(v["official_only"] == v["rebuilt_only"] for v in ordered),
        also_measured=sum(v["also_measured"] for v in ordered),
        examples=ordered[:10],
    )


def _attribution(rows: pl.DataFrame) -> dict:
    """Separate the size of an offset from the residual, without matching players to each other."""
    if "player_id" not in rows:
        return {}
    grouped: dict[tuple, list[tuple[str, int]]] = {}
    for game, team, stat, player, official, rebuilt in (
        rows.filter(pl.col("kind") == "difference")
        .select("game_id", "team_id", "stat", "player_id", "official", "rebuilt")
        .iter_rows()
    ):
        gap = int(Decimal(rebuilt)) - int(Decimal(official))
        grouped.setdefault((game, team, stat), []).append((str(player), gap))
    result: dict[str, dict] = {}
    for (game, team, stat), players in grouped.items():
        above = sum(v for _, v in players if v > 0)
        below = -sum(v for _, v in players if v < 0)
        offset = min(above, below)
        if not offset:
            continue
        group = result.setdefault(stat, dict(offset=0, pairs=0, larger_groups=0, examples=[]))
        group["offset"] += offset
        group["pairs" if len(players) == 2 else "larger_groups"] += 1
        ordered = sorted(players, key=lambda pair: (-abs(pair[1]), pair[0]))
        group["examples"].append(
            dict(
                game_id=str(game),
                team_id=str(team),
                offset=offset,
                net=above - below,
                player_count=len(players),
                players=[dict(player_id=p, gap=v) for p, v in ordered[:10]],
            )
        )
    for group in result.values():
        group["examples"] = sorted(group["examples"], key=lambda x: (-x["offset"], x["game_id"], x["team_id"]))[:5]
    return result


def _linked(teams: pl.DataFrame, players: pl.DataFrame) -> dict:
    """Compare observed changes only. The absence of a discrepancy is never treated as a zero."""

    def gaps(frame: pl.DataFrame) -> dict[tuple, list[int]]:
        out: dict[tuple, list[int]] = {}
        for game, side, stat, left, right in (
            frame.filter(pl.col("kind") == "difference")
            .select("game_id", "team_id", "stat", "official", "rebuilt")
            .iter_rows()
        ):
            out.setdefault((game, side, stat), []).append(int(Decimal(right)) - int(Decimal(left)))
        return out

    team_gaps = gaps(teams)
    player_gaps = gaps(players)
    incomplete = set(players.filter(pl.col("kind") != "difference").select("game_id", "team_id").iter_rows())
    result: dict[str, dict] = {}
    for key, changes in team_gaps.items():
        if key not in player_gaps:
            continue
        if len(changes) != 1:
            raise ValueError("ambiguous team gap")
        game, side, stat = key
        observed = sum(player_gaps[key])
        residual = changes[0] - observed
        item = result.setdefault(stat, dict(shared=0, aligned=0, with_gaps=0, examples=[]))
        item["shared"] += 1
        item["aligned"] += int(residual == 0)
        item["with_gaps"] += int((game, side) in incomplete)
        item["examples"].append(
            dict(
                game_id=str(game),
                team_id=str(side),
                team_gap=changes[0],
                player_gap=observed,
                residual=residual,
                player_lines=len(player_gaps[key]),
                other_player_findings=(game, side) in incomplete,
            )
        )
    for item in result.values():
        item["examples"] = sorted(item["examples"], key=lambda x: (-abs(x["residual"]), x["game_id"], x["team_id"]))[:5]
    return result


def _comparison(before: dict, after: dict) -> dict:
    """Summarize verified table changes without asserting comparability of the samples."""
    if not before["complete"] or not after["complete"] or before["levels"].keys() != after["levels"].keys():
        raise ValueError("two complete audits required")
    levels = {}
    for stem, right in after["levels"].items():
        left = before["levels"][stem]
        kinds = left["counts"].keys() | right["counts"].keys()
        levels[stem] = dict(
            same_detail=left["sha256"] == right["sha256"],
            official_change=right["official"] - left["official"],
            rebuilt_change=right["rebuilt"] - left["rebuilt"],
            findings_change=sum(right["counts"].values()) - sum(left["counts"].values()),
            by_kind={k: right["counts"].get(k, 0) - left["counts"].get(k, 0) for k in kinds},
        )
    return {"baseline_sha256": before["archive_sha256"], "levels": levels}


_Records = dict[tuple, tuple]


def _records(rows: pl.DataFrame) -> _Records:
    """Keep typed keys. A text identifier with leading zeros is distinct from an integer."""
    keys = ["game_id", "team_id"]
    if "player_id" in rows:
        keys.append("player_id")
    valid = rows.filter(~pl.col("kind").is_in(["invalid_official_key", "invalid_rebuilt_key"]))
    return {tuple(row[:-2]): row[-2:] for row in valid.select(*keys, "kind", "stat", "official", "rebuilt").iter_rows()}


def _turnover(old: _Records, new: _Records) -> dict:
    common = old.keys() & new.keys()
    changed = {key for key in common if old[key] != new[key]}
    added = new.keys() - old.keys()
    absent = old.keys() - new.keys()

    def examples(keys: set[tuple]) -> list[dict]:
        out = []
        for key in sorted(keys, key=repr)[:5]:
            fields = ["game_id", "team_id"]
            if len(key) == 5:
                fields.append("player_id")
            item = dict(zip([*fields, "kind", "stat"], key))
            for label, records in [("before", old), ("after", new)]:
                if key in records:
                    left, right = records[key]
                    item[label] = dict(official=left, rebuilt=right)
            out.append(item)
        return out

    return dict(
        new=len(added),
        no_longer_seen=len(absent),
        changed=len(changed),
        unchanged=len(common) - len(changed),
        examples=dict(new=examples(added), no_longer_seen=examples(absent), changed=examples(changed)),
    )


def _game(records: dict[str, _Records], source: str, game_id: str) -> dict:
    """Review a single source without changing any whole-archive totals or exit status."""
    levels: dict[str, list[dict]] = {}
    for level in _levels(source):
        table = records[f"{source}-{level}"]
        matches = []
        for key, (official, rebuilt) in table.items():
            if str(key[0]) != game_id:
                continue
            item = dict(team_id=str(key[1]), kind=key[-2], stat=key[-1], official=official, rebuilt=rebuilt)
            if level == "player":
                item["player_id"] = str(key[2])
            matches.append(item)
        levels[level] = sorted(
            matches, key=lambda item: (item["team_id"], item.get("player_id", ""), item["kind"], item["stat"] or "")
        )
    return dict(source=source, game_id=game_id, levels=levels, matched=sum(map(len, levels.values())))


def _levels(source: str) -> tuple[str, ...]:
    return ("player",) if source == "ESPN NFL players" else ("team", "player")


def _summary(
    folder: Path,
    *,
    receipt: dict | None = None,
    archive: zipfile.ZipFile | None = None,
    records: dict[str, _Records] | None = None,
) -> tuple[list[str], bool, int]:
    """Emit workflow warnings from fixed labels and counts only."""

    def read(member: str) -> bytes:
        return archive.read(member) if archive is not None else (folder / member).read_bytes()

    artifact = "box-audit"
    if "GITHUB_RUN_ID" in os.environ and "GITHUB_RUN_ATTEMPT" in os.environ:
        artifact += f"-{os.environ['GITHUB_RUN_ID']}-{os.environ['GITHUB_RUN_ATTEMPT']}"
    complete = True
    delivery = f"Local results in {folder}"
    if archive is not None:
        delivery = "Offline review of digest-verified archive"
    elif os.environ.get("SDV_BOX_DELIVERED") == "true":
        delivery = f"Details in {artifact}"
    elif "SDV_BOX_DELIVERED" in os.environ or os.environ.get("GITHUB_ACTIONS") == "true":
        complete = False
        delivery = "No detail upload confirmed. Check the upload step and rerun if needed"
        print(f"::warning::{delivery}.")
    lines = [
        "### Box discrepancy audit",
        delivery,
        "",
        "ESPN basketball uses the same sample and cutoff as its parity gates. Counts include missing rows and unreported values.",
        "",
        "| Source | Level | Official rows | Rebuilt rows | Findings |",
        "|---|---|---:|---:|---|",
    ]
    offsets = []
    impacts = []
    diff_lines = []
    levels: dict[str, dict] = {}
    checked = failed = affected = findings = 0
    for source in [*SOURCES, *ESPN_BASKETBALL]:
        team_rows = None
        for level in _levels(source):
            stem = f"{source}-{level}"
            levels[stem] = {"verified": False}
            try:
                r = json.loads(read(f"{stem}.json").decode("utf8"), object_pairs_hook=_unique)
                rows, counts = verified_detail(r, read(f"{stem}.parquet"), level, stem)
                if any(not re.fullmatch(r"[a-zA-Z0-9_]+", k) for k in counts):
                    raise ValueError("unexpected finding label")
                coverage = _coverage(rows)
                impact = _impact(rows)
                opposing = _offsets(rows)
                if opposing.get("games"):
                    offsets.append(f"| {source} | " + " | ".join(f"{v:,}" for v in opposing.values()) + " |")
                movement = _movement(rows)
                diff_lines.extend(_differences(source, level, movement))
                if counts:
                    impacts.append(f"| {source} | {level} | " + " | ".join(f"{v:,}" for v in impact.values()) + " |")
                total = sum(counts.values())
                levels[stem] = dict(
                    verified=True,
                    official=r["official"],
                    rebuilt=r["rebuilt"],
                    sha256=r["sha256"],
                    counts=counts,
                    impact=impact,
                    coverage=coverage,
                    differences=movement,
                    opposing=opposing,
                    attribution=_attribution(rows) if receipt is not None else {},
                    cases=_cases(rows) if receipt is not None else {},
                )
                if receipt is not None:
                    if level == "team":
                        team_rows = rows
                    elif team_rows is not None:
                        levels[stem]["linked"] = _linked(team_rows, rows)
                if records is not None:
                    records[stem] = _records(rows)
                checked += 1
                affected += int(total > 0)
                findings += total
                detail = ", ".join(f"{k} {n:,}" for k, n in sorted(counts.items()))
                lines.append(f"| {source} | {level} | {r['official']:,} | {r['rebuilt']:,} | {detail or '0'} |")
                if total:
                    print(f"::warning::{stem} has {total} box findings. {delivery}.")
            except (
                OSError,
                ValueError,
                KeyError,
                TypeError,
                zipfile.BadZipFile,
                RuntimeError,
                zlib.error,
                EOFError,
                pl.exceptions.PolarsError,
                pl.exceptions.PanicException,
            ):
                failed += 1
                complete = False
                lines.append(f"| {source} | {level} | | | Not validated |")
                print(f"::warning::{stem} was not validated. Check the inputs and validation log.")
    lines.extend(
        [
            "",
            f"Validated {checked}/{checked + failed} levels. {failed} unverified. "
            f"Levels with discrepancies: {affected}. Findings: {findings:,}.",
        ]
    )
    if impacts:
        lines.extend(
            [
                "",
                "#### Games needing review",
                "",
                "Counts are distinct within a level. A game may have both missing rows and different values.",
                "The two findings columns count rows, including repeats.",
                "",
                "| Source | Level | Games | Findings without game ID | Games with missing rows | Games with differences | Most findings in one game |",
                "|---|---|---:|---:|---:|---:|---:|",
                *impacts,
            ]
        )
    if diff_lines:
        lines.extend(
            [
                "",
                "#### Recorded count differences",
                "",
                "Up to five statistics per level by absolute difference. Net is rebuilt minus official. Above and below count rows with two observed numbers.",
                "",
                "| Source | Level | Stat | Above | Below | Net | Absolute | Largest gap |",
                "|---|---|---|---:|---:|---:|---:|---:|",
                *diff_lines,
            ]
        )
    if offsets:
        lines.extend(
            [
                "",
                "#### Opposing player differences",
                "",
                "One group is a game, team and statistic. Opposite errors can cancel even if the team total agrees. Only observed differences are included.",
                "",
                "| Source | Games | Team games | Groups with zero net | Groups with remaining gap | Player differences |",
                "|---|---:|---:|---:|---:|---:|",
                *offsets,
            ]
        )
    if receipt is not None:
        receipt.update(
            version=1,
            complete=complete,
            checked=checked,
            unverified=failed,
            affected=affected,
            findings=findings,
            levels=levels,
        )
    return lines, complete, findings


def summarize(folder: Path) -> list[str]:
    """Return the weekly annotations even when only some sources were delivered."""
    return _summary(folder)[0]


def _offline(
    path: Path, digest: str, receipt: dict, records: dict[str, _Records] | None = None
) -> tuple[list[str], bool, int]:
    """Read the same bytes that were hashed. Never materialize archive member paths."""
    if not re.fullmatch("[0-9a-fA-F]{64}", digest) or not path.is_file():
        raise ValueError("expected a digest and local ZIP")
    limit = 256_000_000
    with path.open("rb") as handle:
        raw = handle.read(limit + 1)
    if len(raw) > limit or hashlib.sha256(raw).hexdigest() != digest.lower():
        raise ValueError("archive size or digest mismatch")
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        expected = {source: {"levels": dict.fromkeys(_levels(source))} for source in [*SOURCES, *ESPN_BASKETBALL]}
        _inventory(archive, expected)
        receipt["archive_sha256"] = digest.lower()
        return _summary(path, receipt=receipt, archive=archive, records=records)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", metavar="INPUT", type=Path, help="Directory of audit tables or a weekly ZIP")
    parser.add_argument(
        "--require-complete",
        action="store_true",
        help="Return 2 for missing or invalid evidence, independently of statistical discrepancies",
    )
    parser.add_argument(
        "--fail-on-findings", action="store_true", help="Return 1 for discrepancies in validated levels"
    )
    parser.add_argument(
        "--json-out", type=Path, help="Write a new JSON receipt including all statistics and unverified levels"
    )
    parser.add_argument(
        "--archive-sha256", help="Treat the input as a ZIP and verify it against this independent SHA-256 digest"
    )
    parser.add_argument("--baseline-zip", type=Path, help="Compare the current ZIP against a second verified ZIP")
    parser.add_argument("--baseline-sha256", help="Independent digest of the comparison ZIP")
    parser.add_argument("--source", choices=[*SOURCES, *ESPN_BASKETBALL], help="Audit source for --game-id")
    parser.add_argument("--game-id", help="Keep the exact game identifier, including leading zeros")
    args = parser.parse_args(argv)
    select = args.source is not None or args.game_id is not None
    if select and not (args.source and args.game_id and args.game_id.strip() and args.archive_sha256 and args.json_out):
        print("::error::Game review requires a source, game ID, ZIP digest and new JSON output path.")
        return 2
    compare = args.baseline_zip is not None or args.baseline_sha256 is not None
    if compare and not (args.baseline_zip and args.baseline_sha256 and args.archive_sha256 and args.json_out):
        print("::error::Comparison requires both ZIP digests, a baseline ZIP and a new JSON output path.")
        return 2
    receipt: dict = {}
    if args.archive_sha256 is not None:
        try:
            current: dict[str, _Records] = {}
            lines, complete, findings = _offline(
                args.directory, args.archive_sha256, receipt, current if compare or select else None
            )
            if select:
                if not complete:
                    raise ValueError("game review needs complete evidence")
                receipt["game"] = _game(current, args.source, args.game_id)
            if compare:
                before: dict = {}
                prior: dict[str, _Records] = {}
                _offline(args.baseline_zip, args.baseline_sha256, before, prior)
                receipt["comparison"] = _comparison(before, receipt)
                for stem, delta in receipt["comparison"]["levels"].items():
                    delta["identities"] = _turnover(prior[stem], current[stem])
                    delta["excluded_before"] = sum(before["levels"][stem]["counts"].values()) - len(prior[stem])
                    delta["excluded_after"] = sum(receipt["levels"][stem]["counts"].values()) - len(current[stem])
                lines.extend(["", "Baseline changes are in the JSON report. Coverage can differ between runs."])
        except (OSError, ValueError, KeyError, zipfile.BadZipFile, RuntimeError, zlib.error, EOFError):
            print("::error::Invalid weekly ZIP, digest or table inventory. Comparisons require two complete audits.")
            return 2
    elif args.directory.is_file():
        print("::error::A weekly ZIP requires --archive-sha256.")
        return 2
    else:
        lines, complete, findings = _summary(args.directory, receipt=receipt)
    table = "\n".join(lines) + "\n"
    if "GITHUB_STEP_SUMMARY" in os.environ:
        with Path(os.environ["GITHUB_STEP_SUMMARY"]).open("a", encoding="utf8") as f:
            f.write(table)
    else:
        print(table)

    if args.json_out is not None:
        try:
            payload = json.dumps(receipt, allow_nan=False, sort_keys=True)
            with args.json_out.open("x", encoding="utf8") as output:
                output.write(payload + chr(10))
        except (OSError, ValueError):
            print("::error::Could not write a new QA receipt. Use a fresh writable path.")
            return 2
    if args.require_complete and not complete:
        return 2
    return int(args.fail_on_findings and findings > 0)


if __name__ == "__main__":
    raise SystemExit(main())
