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


def load_schedule(repo: RawRepo, spec: dict[str, Any], extra_ids: tuple[str, ...] = ()) -> pl.DataFrame:
    """Load and normalize a source's schedule/manifest.

    Args:
        repo: The capture repo.
        spec: The source's ``schedule`` config (path, format, id, season, date, completed).
        extra_ids: Further id columns some capture family keys on.

    Returns:
        A frame with ``id``, ``season``, ``date``, ``completed`` and each of ``extra_ids``.

    Raises:
        OSError, ValueError, KeyError, polars.exceptions.PolarsError: When the schedule
            is missing, unreadable, or lacks a configured column.
    """
    repo.materialize([spec["path"]])
    path = repo.root / spec["path"]
    if spec.get("format", "parquet") == "json":
        rows = json.loads(path.read_text(encoding="utf-8"))
        frame = pl.DataFrame(rows, infer_schema_length=None)
    else:
        frame = _read_parquet(path)
    done = spec["completed"]
    date_col = pl.col(spec["date"])
    if frame.schema[spec["date"]] in (pl.Date, pl.Datetime) or isinstance(frame.schema[spec["date"]], pl.Datetime):
        date_expr = date_col.cast(pl.Date)
    else:
        date_expr = date_col.cast(pl.String).str.slice(0, 10).str.to_date("%Y-%m-%d", strict=False)
    cols = [
        normalize_id(pl.col(spec["id"]), frame.schema[spec["id"]]).alias("id"),
        pl.col(spec["season"]).cast(pl.Int64).alias("season"),
        date_expr.alias("date"),
        pl.col(done["column"]).is_in(done["in"]).fill_null(False).alias("completed"),
    ]
    cols += [normalize_id(pl.col(c), frame.schema[c]).alias(c) for c in extra_ids if c != spec["id"]]
    return frame.select(cols).filter(pl.col("id").is_not_null()).unique("id", keep="last", maintain_order=True)
