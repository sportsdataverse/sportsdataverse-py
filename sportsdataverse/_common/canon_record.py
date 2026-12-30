"""One or more games of play-by-play in the shared record: the container, its checks, and parquet files.

A :class:`GameRecord` always holds every table of its sport with the full schema of
:mod:`sportsdataverse._common.canon_schema`; a table with nothing to say has no rows. Build one with
:func:`make_record`, check it with :func:`validate_record`.

**Internal** -- not re-exported at the top-level ``sportsdataverse`` package.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import polars as pl

from sportsdataverse._common.canon_schema import Table, tables
from sportsdataverse._common.canon_schema import frame as table_frame
from sportsdataverse._common.canon_vocab import canonical_vocab

__all__ = [
    "GameRecord",
    "concat_records",
    "make_record",
    "read_record",
    "record_problems",
    "validate_record",
    "write_record",
]


@dataclass(frozen=True)
class GameRecord:
    """The tables of one or more games of one sport. ``record["events"]`` is the events table."""

    sport: str
    tables: dict[str, pl.DataFrame]

    def __getitem__(self, name: str) -> pl.DataFrame:
        return self.tables[name]


def make_record(sport: str, rows: Mapping[str, pl.DataFrame | Iterable[Mapping[str, Any]]]) -> GameRecord:
    """A record from rows: every table of the sport, typed, those without rows empty.

    Args:
        sport: The sport.
        rows: Table name to its rows: a frame, or one mapping of column to value per row.

    Returns:
        The record, not yet validated.

    Raises:
        ValueError: A table the sport does not have, or a column its table does not have.

    Example:
        >>> from sportsdataverse._common.canon_record import make_record
        >>> make_record("football", {"games": [{"game_key": "401767509"}]})["events"].height
        0
    """
    schema = tables(sport)
    unknown = sorted(set(rows) - set(schema))
    if unknown:
        raise ValueError(f"{sport} has no table {unknown}")
    return GameRecord(sport, {name: table_frame(table, rows.get(name, ())) for name, table in schema.items()})


def record_problems(record: GameRecord) -> list[str]:
    """Everything that breaks the record's rules, in words; empty for a sound record.

    Checks each table's schema and primary key, that keys were not built from floats, that rows belong to a game and
    an event of the record, that events run 1 to n in each game, and that types, outcomes and roles are in the
    vocabulary.

    Args:
        record: The record.

    Returns:
        One line per problem.

    Example:
        >>> from sportsdataverse._common.canon_record import make_record, record_problems
        >>> record_problems(make_record("football", {}))
        []
    """
    schema = tables(record.sport)
    if set(record.tables) != set(schema):
        return [f"tables differ from the sport's: {sorted(set(record.tables) ^ set(schema))}"]
    shape = [line for name, table in schema.items() for line in _schema_problems(name, table, record[name])]
    if shape:
        return shape  # the checks below read columns by name
    keys = [line for name, table in schema.items() for line in _key_problems(name, table, record[name])]
    return keys + _link_problems(record) + _order_problems(record["events"]) + _vocab_problems(record)


def validate_record(record: GameRecord) -> GameRecord:
    """The record itself, if it is sound.

    Args:
        record: The record.

    Returns:
        ``record``, unchanged.

    Raises:
        ValueError: The record breaks a rule; the message lists every one (see :func:`record_problems`).

    Example:
        >>> from sportsdataverse._common.canon_record import make_record, validate_record
        >>> validate_record(make_record("football", {})).sport
        'football'
    """
    problems = record_problems(record)
    if problems:
        raise ValueError("not a valid record:\n" + "\n".join(problems))
    return record


def _schema_problems(name: str, table: Table, frame: pl.DataFrame) -> list[str]:
    found = list(frame.schema.items())
    want = list(table.columns.items())
    if found[: len(want)] == want and (table.open or len(found) == len(want)):
        return []
    wrong = [c for c, dtype in found if c not in table.columns or table.columns[c] != dtype]
    missing = [c for c in table.columns if c not in frame.columns]
    return [f"{name}: columns differ (wrong {wrong}, missing {missing}, or out of order)"]


#: Key columns that may be null: a box row for a team, a provenance row for a whole game or category.
_NULLABLE_KEYS = {("provenance", "event_key"), ("box_provenance", "team_key"), ("box_provenance", "player_key")}


def _key_problems(name: str, table: Table, frame: pl.DataFrame) -> list[str]:
    required = [c for c in table.key if (name, c) not in _NULLABLE_KEYS]
    lines = [
        f"{name}: {nulls} rows have no {column}"
        for column in dict.fromkeys([*required, "game_key"])
        if (nulls := frame[column].null_count())
    ]
    if repeats := int(frame.select(pl.struct(table.key).is_duplicated().sum()).item()):
        lines.append(f"{name}: {repeats} rows share a key {table.key}")
    lines.extend(
        f"{name}: {floats} values of {column} were built from a float"
        for column, dtype in frame.schema.items()
        if column.endswith("_key") and dtype == pl.String
        if (floats := int(frame[column].str.contains(r"^[+-]?\d+\.0+$").sum()))
    )
    return lines


def _orphans(child: pl.DataFrame, column: str, parent: pl.DataFrame, key: str) -> int:
    """Count child rows with a non-null reference missing from the parent keys."""
    reference = pl.col(column)
    missing = reference.is_not_null() & ~reference.is_in(parent[key].implode())
    return int(child.select(missing.sum()).item())


def _link_problems(record: GameRecord) -> list[str]:
    events = record["events"]
    links = [(name, "game_key", "games", "game_key") for name in record.tables if name != "games"]
    links += [
        (name, "event_key", "events", "event_key")
        for name, frame in record.tables.items()
        if name != "events" and "event_key" in frame.columns
    ]
    links += [
        ("events", "parent_event_key", "events", "event_key"),
        ("events", "possession_key", "possessions", "possession_key"),
        ("possessions", "start_event_key", "events", "event_key"),
        ("possessions", "end_event_key", "events", "event_key"),
    ]
    lines = []
    for name, column, parent, key in links:
        if count := _orphans(record[name], column, record[parent], key):
            lines.append(f"{name}: {count} values of {column} are not in {parent}")
    if half := events.filter(pl.col("parent_event_key").is_null() != pl.col("link_type").is_null()).height:
        lines.append(f"events: {half} rows have a parent without a link type, or the reverse")
    return lines


def _order_problems(events: pl.DataFrame) -> list[str]:
    counted = events.with_columns(_n=pl.int_range(1, pl.len() + 1).over("game_key"))
    wrong = counted.filter(pl.col("event_seq").ne_missing(pl.col("_n")))["game_key"].n_unique()
    return [f"events: event_seq does not run 1 to n in {wrong} games"] if wrong else []


def _vocab_problems(record: GameRecord) -> list[str]:
    events = record["events"]
    if events.is_empty():
        return []
    families = canonical_vocab(record.sport)["families"]
    lines = []
    for family, kind, subtype, outcome in (
        events.select("event_family", "event_type", "event_subtype", "outcome").unique(maintain_order=True).iter_rows()
    ):
        known = families.get(family, {}).get(kind)
        if known is None:
            lines.append(f"events: no type {family}.{kind}")
        elif subtype is not None and subtype not in known["subtypes"]:
            lines.append(f"events: {family}.{kind} has no subtype {subtype}")
        elif outcome is not None and outcome not in known["outcomes"]:
            lines.append(f"events: {family}.{kind} has no outcome {outcome}")
    return lines or _role_problems(record, families)


def _role_problems(record: GameRecord, families: dict[str, Any]) -> list[str]:
    every = canonical_vocab(record.sport)["roles"]
    types = record["events"].select("event_key", "event_family", "event_type")
    pairs = (
        record["event_participants"]
        .join(types, on="event_key", how="inner")
        .select("event_family", "event_type", "role")
        .unique(maintain_order=True)
    )
    lines = []
    for family, kind, role in pairs.iter_rows():
        allowed = families[family][kind]["roles"]
        if role not in (every if allowed == "any" else allowed):
            lines.append(f"event_participants: {family}.{kind} has no role {role}")
    return lines


def concat_records(records: Iterable[GameRecord]) -> GameRecord:
    """Several records of one sport as one, games in the order given.

    Args:
        records: At least one record, all of the same sport.

    Returns:
        One record with every table stacked. A flag only some records have is null for the others.

    Raises:
        ValueError: No records, or records of different sports.

    Example:
        >>> from sportsdataverse._common.canon_record import concat_records, make_record
        >>> one, two = (make_record("football", {"games": [{"game_key": k}]}) for k in ("1", "2"))
        >>> concat_records([one, two])["games"].height
        2
    """
    records = list(records)
    sports = {record.sport for record in records}
    if len(sports) != 1:
        raise ValueError(f"expected records of one sport, got {sorted(sports)}")
    return GameRecord(
        records[0].sport,
        {name: pl.concat([r[name] for r in records], how="diagonal") for name in records[0].tables},
    )


def write_record(record: GameRecord, folder: str | Path) -> None:
    """Write a record as parquet, one file per table, league and season: ``{table}/{league}_{season}.parquet``.

    A file that is already there is replaced, so write a season whole.

    Args:
        record: The record.
        folder: Where the tables go.

    Raises:
        ValueError: A game has no league or no season, so it has no file to go in. Nothing is written.

    Example:
        >>> from sportsdataverse._common.canon_record import write_record  # doctest: +SKIP
        >>> write_record(record, "canonical/football")  # doctest: +SKIP
    """
    seasons = record["games"].select("game_key", "league", "season")
    if homeless := seasons.filter(pl.col("league").is_null() | pl.col("season").is_null())["game_key"].to_list():
        raise ValueError(f"games without a league or a season: {homeless}")
    for league, season in seasons.select("league", "season").unique().iter_rows():
        games = seasons.filter(pl.col("league") == league, pl.col("season") == season)
        for name, frame in record.tables.items():
            path = Path(folder) / name / f"{league}_{season}.parquet"
            path.parent.mkdir(parents=True, exist_ok=True)
            frame.join(games.select("game_key"), on="game_key", how="semi", maintain_order="left").write_parquet(path)


def read_record(sport: str, folder: str | Path, league: str, season: int) -> GameRecord:
    """Read back one league season written by :func:`write_record`.

    Args:
        sport: The sport.
        folder: The folder it was written to.
        league: The league, for example ``"cfb"``.
        season: The season.

    Returns:
        The record.

    Example:
        >>> from sportsdataverse._common.canon_record import read_record  # doctest: +SKIP
        >>> read_record("football", "canonical/football", "cfb", 2025)  # doctest: +SKIP
    """
    return GameRecord(
        sport, {name: pl.read_parquet(Path(folder) / name / f"{league}_{season}.parquet") for name in tables(sport)}
    )
