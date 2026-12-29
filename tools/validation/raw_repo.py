"""Read-only access to a ``-raw`` capture repo for the scraping-domain checks.

Listings come from ``git ls-tree HEAD`` (what is committed is what downstream
``-data`` repos consume), so they work the same on a full local checkout and on
the cron's ``--depth 1 --filter=blob:none`` partial clone, where only trees are
present. An empty capture is caught from the listing alone: its blob id is git's
well-known empty-blob hash, so no file content is needed for that.

File contents are read from the working tree. On a sparse partial clone the
needed files are first added to the sparse-checkout set in one batch
(:meth:`RawRepo.materialize`), which fetches their blobs together instead of
one lazy round trip per object.

The schedule loaders normalize each repo's own schedule/manifest to one frame
with ``id`` (String), ``season`` (Int64), ``date`` (Date) and ``completed``
(Boolean), plus any extra id columns a capture family keys on.
"""

from __future__ import annotations

import gzip
import json
import re
import subprocess
import zlib
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import polars as pl

#: ``git hash-object /dev/null``: the blob id of a zero-byte file.
EMPTY_BLOB = "e69de29bb2d1d6434b8b29ae775ad8c2e48c5391"


@dataclass(frozen=True)
class Entry:
    """One committed file in a listed directory."""

    path: str  # repo-relative, forward slashes
    name: str
    oid: str

    @property
    def empty(self) -> bool:
        return self.oid == EMPTY_BLOB


class RawRepo:
    """A ``-raw`` checkout: committed listings plus working-tree reads."""

    def __init__(self, root: Path) -> None:
        self.root = Path(root)

    def _git(self, *args: str, stdin: bytes | None = None) -> bytes:
        proc = subprocess.run(
            ["git", "-C", str(self.root), *args],
            input=stdin,
            capture_output=True,
            check=False,
        )
        if proc.returncode != 0:
            raise RuntimeError(
                f"git {' '.join(args[:3])} failed in {self.root}: {proc.stderr.decode(errors='replace')}"
            )
        return proc.stdout

    def head(self) -> str:
        """The commit the listings describe."""
        return self._git("rev-parse", "HEAD").decode().strip()

    def list_dir(self, rel: str) -> list[Entry]:
        """Committed blobs directly under ``rel`` (not recursive); [] when the directory is absent.

        Args:
            rel: Repo-relative directory.

        Returns:
            One :class:`Entry` per file.
        """
        rel = rel.strip("/")
        out = self._git("ls-tree", "-z", "--full-tree", "HEAD", "--", rel + "/")
        entries = []
        for rec in out.split(b"\0"):
            if not rec:
                continue
            meta, _, path = rec.decode("utf-8").partition("\t")
            _mode, kind, oid = meta.split(" ")
            if kind != "blob":
                continue
            entries.append(Entry(path=path, name=path.rsplit("/", 1)[-1], oid=oid))
        return entries

    def list_subdirs(self, rel: str) -> list[str]:
        """Names of the committed directories directly under ``rel``; [] when it is absent."""
        rel = rel.strip("/")
        out = self._git("ls-tree", "-z", "--full-tree", "HEAD", "--", rel + "/")
        names = []
        for rec in out.split(b"\0"):
            if rec:
                meta, _, path = rec.decode("utf-8").partition("\t")
                if meta.split(" ")[1] == "tree":
                    names.append(path.rsplit("/", 1)[-1])
        return names

    def _sparse(self) -> bool:
        proc = subprocess.run(
            ["git", "-C", str(self.root), "config", "--get", "core.sparseCheckout"],
            capture_output=True,
            check=False,
        )
        return proc.stdout.decode().strip().lower() == "true"

    def materialize(self, paths: list[str]) -> None:
        """Make ``paths`` readable from the working tree (a no-op on a full checkout).

        Args:
            paths: Repo-relative file paths.
        """
        missing = [p for p in paths if not (self.root / p).exists()]
        if not missing or not self._sparse():
            return
        patterns = "\n".join("/" + p.lstrip("/") for p in missing) + "\n"
        self._git("sparse-checkout", "add", "--stdin", stdin=patterns.encode())

    def read_bytes(self, rel: str) -> bytes:
        """The file's bytes from the working tree."""
        return (self.root / rel).read_bytes()

    def read_json(self, rel: str) -> Any:
        """Parse a capture (``.json`` or ``.json.gz``).

        Raises:
            OSError, EOFError, ValueError: When the file is unreadable, truncated, corrupt or not JSON.
        """
        raw = self.read_bytes(rel)
        if rel.endswith(".gz"):
            try:
                raw = gzip.decompress(raw)
            except zlib.error as exc:  # not an OSError: damaged bytes inside an intact gzip wrapper
                raise ValueError(f"corrupt gzip data: {exc}") from exc
        return json.loads(raw.decode("utf-8"))


def normalize_id(col: pl.Expr, dtype: pl.DataType) -> pl.Expr:
    """An id column as String with no float residue (``401.0`` -> ``"401"``)."""
    if dtype.is_integer():
        return col.cast(pl.String)
    if dtype.is_float():
        return col.cast(pl.Int64).cast(pl.String)
    return col.cast(pl.String).str.strip_chars().str.replace(r"\.0$", "")


def id_text(value: Any) -> str | None:
    """A JSON id value as the same string form :func:`normalize_id` gives."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, float):
        return str(int(value)) if value.is_integer() else str(value)
    text = str(value).strip()
    return text[:-2] if text.endswith(".0") else text


def _read_parquet(path: Path) -> pl.DataFrame:
    try:
        return pl.read_parquet(path)
    except pl.exceptions.ComputeError:
        # R-written parquet can carry non-UTF-8 key-value metadata (an R
        # attributes blob) that polars refuses; the columns themselves are fine.
        import pyarrow as pa
        import pyarrow.parquet as pq

        table = pq.read_table(path)
        schema = pa.schema([f.remove_metadata() for f in table.schema])
        return pl.from_arrow(pa.Table.from_arrays(table.columns, schema=schema))  # type: ignore[return-value]


def _schedule_paths(repo: RawRepo, path: str) -> list[str]:
    """The schedule file, or, for a ``{season}`` path, every committed season's file in season order.

    Raises:
        FileNotFoundError: When a ``{season}`` path matches no committed file.
    """
    if "{season}" not in path:
        return [path]
    parent, _, name = path.rpartition("/")
    head, _, tail = name.partition("{season}")
    pattern = re.compile(re.escape(head) + r"\d{4}" + re.escape(tail))
    found = sorted(e.path for e in repo.list_dir(parent) if pattern.fullmatch(e.name))
    if not found:
        raise FileNotFoundError(f"no committed file matches {path}")
    return found


def _league_schedule(path: Path) -> pl.DataFrame:
    """One stats.nba.com / stats.wnba.com ``scheduleleaguev2`` capture, ``{END season}.json``, one row per game."""
    days = json.loads(path.read_text(encoding="utf-8"))["leagueSchedule"]["gameDates"]
    rows = [
        {
            "game_id": game["gameId"],
            "season": path.stem,
            "game_date": game["gameDateEst"],
            "game_status": game["gameStatus"],
            # The third character of a game id: 1 preseason, 2 regular season, 3 All-Star, 4 playoffs,
            # 5 play-in, 6 NBA Cup final. (The WNBA files its Commissioner's Cup final under 5.)
            "game_type": game["gameId"][2],
        }
        for day in days
        for game in day["games"]
    ]
    return pl.DataFrame(rows, schema_overrides={"game_status": pl.Int64})


def _crosswalk(path: Path) -> pl.DataFrame:
    """One season's id crosswalk, ``{END season}.json``: every contest the scraper knows, with its ESPN game id.

    It has no dates or results; those come from the linked source (``link`` in :func:`load_schedule`).
    """
    rows = json.loads(path.read_text(encoding="utf-8"))
    ids = {"contest_id": pl.String, "espn_game_id": pl.String}
    return pl.DataFrame(rows, schema=ids).with_columns(
        pl.lit(path.stem).alias("season"),
        pl.lit(None, dtype=pl.Date).alias("date"),
        pl.lit(False).alias("completed"),
    )


def _read_schedule(path: Path, fmt: str) -> pl.DataFrame:
    if fmt == "crosswalk":
        return _crosswalk(path)
    if fmt == "scheduleleaguev2":
        return _league_schedule(path)
    if fmt == "json":
        return pl.DataFrame(json.loads(path.read_text(encoding="utf-8")), infer_schema_length=None)
    if fmt == "csv":
        return pl.read_csv(path, infer_schema=False)  # every column as text: ids and dates are normalized below
    return _read_parquet(path)


def _yearless_date(date: pl.Expr, season: pl.Expr, start_month: int) -> pl.Expr:
    """A date from ``"Wed, Nov 26"`` and its END-year season: months from ``start_month`` on fall in the year before.

    The weekday is checked against the result, so a season labelled with the wrong year gives null, not a wrong date.
    """
    text = date.cast(pl.String).str.strip_chars()
    month_day = text.str.replace(r"^\w{3},\s*", "")
    # 2000 is a leap year, so "Feb 29" parses; only the month is read from this one.
    month = (month_day + pl.lit(" 2000")).str.to_date("%b %d %Y", strict=False).dt.month()
    year = season.cast(pl.Int64) - (month >= start_month).cast(pl.Int64)
    parsed = (month_day + pl.lit(" ") + year.cast(pl.String)).str.to_date("%b %d %Y", strict=False)
    return pl.when(parsed.dt.strftime("%a") == text.str.slice(0, 3)).then(parsed)


def _contest_links(frame: pl.DataFrame, column: str) -> pl.DataFrame:
    """Keep auditing unaffected games without using disputed IDs as evidence of coverage."""
    # Football can carry the same claim twice (one row per team). Count distinct
    # claims before dropping duplicates, including a conflict across seasons.
    frame = frame.with_columns(pl.col(column).replace("", None))
    if frame["id"].null_count() or (frame["id"] == "").any():
        raise ValueError("missing NCAA contest ID")
    disputed = (pl.struct("season", column).n_unique().over("id") > 1) | (
        pl.col(column).is_not_null() & (pl.col("id").n_unique().over(column) > 1)
    )
    return frame.with_columns(disputed.alias("ambiguous_link")).with_columns(
        pl.when(~pl.col("ambiguous_link")).then(pl.col(column)).alias(column)
    )


def link_schedule(sched: pl.DataFrame, linked: pl.DataFrame, column: str, season_shift: int = 0) -> pl.DataFrame:
    """Date and complete ``sched``'s games from a second source's schedule, and add the games it lacks.

    A scraper that finds its own games cannot show that it stopped finding them: its schedule ends where its
    captures do, which reads as the off-season. The second source knows the games were played.

    Args:
        sched: The source's own schedule, with the second source's game id in ``column``.
        linked: The second source's normalized schedule.
        column: The column of ``sched`` holding ``linked``'s ``id``.
        season_shift: Added to ``linked``'s season to give this source's label for it.

    Returns:
        ``sched`` with a missing date filled and ``completed`` set where either source says so, then one row with
        a null ``id`` per game of ``linked`` that no row points at, from ``sched``'s first season on.
        ``linked_completed`` is the second source's word alone (false for a game it does not have).

    Raises:
        ValueError: When the two game ids do not share a dtype.
    """
    availability = "play_by_play_available"
    other = linked.select(
        pl.col("id").alias(column),
        (pl.col("season") + season_shift).alias("season"),
        pl.col("date").alias("_date"),
        pl.col("completed").alias("_completed"),
        *(pl.col(key) for key in ("home_id", "away_id") if key in linked.columns),
        pl.col(availability) if availability in linked.columns else pl.lit(None, dtype=pl.Boolean).alias(availability),
    )
    if sched.schema[column] != other.schema[column]:
        raise ValueError(f"{column}: {sched.schema[column]} here, {other.schema[column]} in the linked schedule")
    own = (
        sched.join(other, on=[column, "season"], how="left", validate="m:1")
        .with_columns(
            pl.coalesce("date", "_date").alias("date"),
            (pl.col("completed") | pl.col("_completed").fill_null(False)).alias("completed"),
            pl.col("_completed").fill_null(False).alias("linked_completed"),
        )
        .drop("_date", "_completed")
    )
    unlinked = (
        other.join(sched, on=[column, "season"], how="anti")
        .filter(pl.col("season") >= sched.get_column("season").min())
        .rename({"_date": "date", "_completed": "completed"})
        .with_columns(pl.col("completed").alias("linked_completed"))
    )
    return pl.concat([own, unlinked], how="diagonal")


def load_schedule(
    repo: RawRepo, spec: dict[str, Any], extra_ids: tuple[str, ...] = (), linked: pl.DataFrame | None = None
) -> pl.DataFrame:
    """Load and normalize a source's schedule/manifest.

    Args:
        repo: The capture repo.
        spec: The source's ``schedule`` config: ``path`` (with ``{season}`` for one file per season),
            ``format`` (``parquet``, ``json``, ``csv``, ``scheduleleaguev2`` for the NBA and WNBA stats
            APIs' season schedule, or ``crosswalk`` for the NCAA repos' contest-to-ESPN id files), ``id``,
            ``season``, ``date``, ``completed``
            (``column`` with ``in`` or ``starts_with``), and optionally ``newest_files`` (read only that many
            of the newest season files), ``keep`` (``column`` + ``in``: the
            only rows the scraper captures), ``date_format`` (of the date's first 10
            characters; default ``%Y-%m-%d``),
            ``yearless_date_start_month`` (the date carries a weekday,
            month and day; the year comes from the season) and ``link`` (``source``, ``column`` and
            ``season_shift``: see :func:`link_schedule`).
        extra_ids: Further id columns some capture family keys on.
        linked: The normalized schedule of the ``link`` source; required when ``spec`` has one.

    Returns:
        A frame with ``id``, ``season``, ``date``, ``completed`` and each of ``extra_ids`` (with a ``link``, also
        its ``column`` and ``linked_completed``, and a null ``id`` for the games only the linked source has).

    Raises:
        OSError, ValueError, KeyError, polars.exceptions.PolarsError: When the schedule
            is missing, unreadable, or lacks a configured column, or a ``link`` has no ``linked`` schedule.
    """
    link = spec.get("link")
    if link and linked is None:
        raise ValueError(f"the schedule links to {link['source']}, whose schedule was not given")
    if link:
        extra_ids = (*extra_ids, link["column"])
    paths = _schedule_paths(repo, spec["path"])[-int(spec.get("newest_files", 0)) :]
    repo.materialize(paths)
    fmt = spec.get("format", "parquet")
    frame = pl.concat([_read_schedule(repo.root / p, fmt) for p in paths], how="diagonal")
    if "keep" in spec:
        frame = frame.filter(pl.col(spec["keep"]["column"]).is_in(spec["keep"]["in"]))
    done = spec["completed"]
    status = pl.col(done["column"])
    completed = status.str.starts_with(done["starts_with"]) if "starts_with" in done else status.is_in(done["in"])
    date_col = pl.col(spec["date"])
    if "yearless_date_start_month" in spec:
        date_expr = _yearless_date(date_col, pl.col(spec["season"]), spec["yearless_date_start_month"])
    elif frame.schema[spec["date"]] in (pl.Date, pl.Datetime) or isinstance(frame.schema[spec["date"]], pl.Datetime):
        date_expr = date_col.cast(pl.Date)
    else:
        date_format = spec.get("date_format", "%Y-%m-%d")
        date_expr = date_col.cast(pl.String).str.slice(0, 10).str.to_date(date_format, strict=False)
    cols = [
        normalize_id(pl.col(spec["id"]), frame.schema[spec["id"]]).alias("id"),
        pl.col(spec["season"]).cast(pl.Int64).alias("season"),
        date_expr.alias("date"),
        completed.fill_null(False).alias("completed"),
    ]
    cols += [normalize_id(pl.col(c), frame.schema[c]).alias(c) for c in extra_ids if c != spec["id"]]
    # Never coerce strings such as "false" into evidence that plays exist.
    if not link and frame.schema.get("play_by_play_available") == pl.Boolean:
        cols.append(pl.col("play_by_play_available"))
    if spec.get("matchup_ids"):
        cols.extend(pl.col(key) for key in ("home_id", "away_id") if key in frame.columns and key not in extra_ids)
    normalized = frame.select(cols)
    if link:
        normalized = _contest_links(normalized, link["column"])
    # A disputed contest must remain visible even when only its earlier season is audited.
    keys = ["id", "season"] if link else ["id"]
    sched = normalized.filter(pl.col("id").is_not_null()).unique(keys, keep="last", maintain_order=True)
    if link and linked is not None:
        sched = link_schedule(sched, linked, link["column"], int(link.get("season_shift", 0)))
    return sched
