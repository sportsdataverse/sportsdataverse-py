"""Reader for Retrosheet's downloads (retrosheet.org): zip archives of CSV tables, event files and rosters.

Retrosheet publishes files, not a query API. An archive is downloaded when a loader asks for it, a second apart, and
the last one is kept in memory and read again for a quarter of an hour, so a season's batting, pitching, fielding and
team statistics, which share an archive, cost one download.
"""

from __future__ import annotations

import io
import time
import warnings
import zipfile
import zlib
from dataclasses import dataclass, replace
from typing import Any

import polars as pl

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse._league_feeds import _RETRY, LeagueFeed
from sportsdataverse.dl_utils import download
from sportsdataverse.errors import AssetFetchError, NoDataError, SchemaDriftWarning

__all__: list = []

RETROSHEET = "https://www.retrosheet.org"
#: Chadwick Baseball Bureau's copy of Retrosheet's season folders; the game logs are read from it.
CHADWICK_RETROSHEET = "https://raw.githubusercontent.com/chadwickbureau/retrosheet/master"

FEED = LeagueFeed(min_interval=1.0)
#: Seconds the last archive is kept, and the largest archive kept.
KEEP_SECONDS = 900.0
KEEP_BYTES = 100_000_000


@dataclass
class _ArchiveCache:
    """Keep at most one validated archive, including its fetch time."""

    entry: tuple[str, float, bytes] | None = None


_cache = _ArchiveCache()

#: What Retrosheet types where a number is not known, or was not played. Each reads as null in an integer column.
STRAYS = ("?", "x", "X", "1-5", "6500?", "<1000", "hot", "cool", "unknown")


def _cols(text: str) -> tuple[str, ...]:
    return tuple(text.split())


@dataclass(frozen=True)
class Table:
    """How one table's columns are typed. Every column not named here is text."""

    ints: tuple[str, ...] = ()
    dates: tuple[str, ...] = ()
    bools: tuple[str, ...] = ()
    floats: tuple[str, ...] = ()
    #: Flags and codes Retrosheet types in either case (``y`` and ``Y``).
    lower: tuple[str, ...] = ()
    #: Codes padded with spaces to one width.
    padded: tuple[str, ...] = ()
    date_format: str = "%Y%m%d"
    #: The number the file writes in an integer column for one that is not known.
    unknown: int | None = None


_B = "b_pa b_ab b_r b_h b_d b_t b_hr b_rbi b_sh b_sf b_hbp b_w b_iw b_k b_sb b_cs b_gdp b_xi b_roe"
_P = "p_ipouts p_noout p_bfp p_h p_d p_t p_hr p_r p_er p_w p_iw p_k p_hbp p_wp p_bk p_sh p_sf p_sb p_cs p_pb"
_D = "d_po d_a d_e d_dp d_tp d_pb d_wp d_sb d_cs"
_G = "number win loss tie"


def _nine(stem: str, first: int = 1) -> str:
    return " ".join(f"{stem}{i}" for i in range(first, 10))


TABLES: dict[str, Table] = {
    "games": Table(
        ints=_cols("number innings tiebreaker timeofgame attendance temp windspeed vruns hruns season"),
        dates=("date", "suspend"),
        bools=("usedh", "htbf"),
        lower=_cols("forfeit line batteries lineups box pbp"),
        unknown=-1,
    ),
    "players": Table(
        ints=_cols("g g_p g_sp g_rp g_c g_1b g_2b g_3b g_ss g_lf g_cf g_rf g_of g_dh g_ph g_pr season"),
        dates=("first_g", "last_g"),
    ),
    "team_stats": Table(
        ints=_cols(" ".join(f"inn{i}" for i in range(1, 29)) + f" lob {_B} {_P} {_D} {_G}"),
        dates=("date",),
        lower=("box", "pbp"),
    ),
    "batting": Table(ints=_cols(f"b_lp b_seq {_B} dh ph pr {_G}"), dates=("date",), lower=("box", "pbp")),
    "pitching": Table(ints=_cols(f"p_seq {_P} wp lp save p_gs p_gf p_cg {_G}"), dates=("date",), lower=("box", "pbp")),
    "fielding": Table(ints=_cols(f"d_seq d_pos d_ifouts {_D} d_gs {_G}"), dates=("date",), lower=("box", "pbp")),
    "plays": Table(
        ints=_cols(
            "inning top_bot vis_home score_v score_h lp bat_f balls strikes nump pa ab single double triple hr sh sf "
            "hbp walk k xi roe fc othout noout oth bip bunt ground fly line iw gdp othdp tp fle wp pb bk oa di "
            "sb2 sb3 sbh cs2 cs3 csh pko1 pko2 pko3 k_safe outs_pre outs_post ur_b ur1 ur2 ur3 "
            "rbi_b rbi1 rbi2 rbi3 runs rbi er tur batout1 batout2 batout3 brout_b brout1 brout2 brout3 firstf "
            f"dpopp pivot pn {_nine('e')} {_nine('lf')} {_nine('po', 0)} {_nine('a')}"
        ),
        dates=("date",),
        lower=("pbp",),
    ),
}
#: The file each table is in, inside a season's or subset's archive.
MEMBERS = {
    "games": "gameinfo.csv",
    "players": "allplayers.csv",
    "team_stats": "teamstats.csv",
    "batting": "batting.csv",
    "pitching": "pitching.csv",
    "fielding": "fielding.csv",
    "plays": "plays.csv",
}


def _keep_text(table: Table, *names: str) -> Table:
    """``table`` with the named columns left as text."""
    return replace(
        table,
        ints=tuple(c for c in table.ints if c not in names),
        dates=tuple(c for c in table.dates if c not in names),
    )


def _fetch(url: str) -> bytes:
    with FEED.throttle(), _rt._transport_errors(url):
        # The archives reach 600 MB and are never sent twice in a call, so none belongs in the response cache.
        resp = download(url=url, retry_statuses=_RETRY, cache_ttl=0)
    # A file's address that answers 204 holds no file: unknown, never an absent season.
    with _rt._no_content_unknown(_rt._where(url)):
        _rt._check_no_content(getattr(resp, "status_code", None))
    _rt._check_response(resp, url)
    content: bytes = resp.content
    if content.lstrip()[:1] in (b"", b"<"):
        raise AssetFetchError(f"{_rt._where(url)} answered with an empty body or a web page, not the file")
    return content


def _archive(path: str) -> zipfile.ZipFile:
    """Open one of retrosheet.org's archives, from memory when it was the last one read."""
    url = f"{RETROSHEET}/{path}"
    kept = _cache.entry
    if kept and kept[0] == url and time.monotonic() - kept[1] < KEEP_SECONDS:
        return zipfile.ZipFile(io.BytesIO(kept[2]))
    content = _fetch(url)
    try:
        archive = zipfile.ZipFile(io.BytesIO(content))
    except zipfile.BadZipFile as error:
        raise AssetFetchError(f"{_rt._where(url)} answered with something other than a zip archive") from error
    if not any(not item.is_dir() for item in archive.infolist()):
        archive.close()
        raise AssetFetchError(f"{_rt._where(url)} answered with an empty zip archive")
    _cache.entry = (url, time.monotonic(), content) if len(content) <= KEEP_BYTES else None
    return archive


def _season_list(seasons: Any) -> list[int]:
    """The seasons asked for, each once."""
    return list(dict.fromkeys(_rt._as_season_list(seasons)))


def _bytes(archive: zipfile.ZipFile, name: str) -> bytes:
    """One file of an archive. A damaged one is a failed download, not an absent file, and is not kept for a retry."""
    try:
        return archive.read(name)
    except (zipfile.BadZipFile, zlib.error, EOFError, NotImplementedError, RuntimeError) as error:
        _cache.entry = None
        raise AssetFetchError(f"{name} in a Retrosheet archive is damaged: {error}") from error


def _member(archive: zipfile.ZipFile, name: str) -> bytes | None:
    """The file of that name, in any folder of the archive (one season's files are in a folder), or None."""
    for info in archive.infolist():
        if info.filename.rsplit("/", 1)[-1].lower() == name.lower():
            return _bytes(archive, info.filename)
    return None


def _required(archive: zipfile.ZipFile, name: str, path: str) -> bytes:
    data = _member(archive, name)
    if data is None:
        raise NoDataError(f"{RETROSHEET}/{path} holds no {name}")
    return data


def _text(data: bytes) -> str:
    """Decode a file. Nearly all are ASCII and the rest UTF-8, but Retrosheet's older ones have been cp1252."""
    try:
        return data.decode("utf-8")
    except UnicodeDecodeError:
        return data.decode("cp1252", errors="replace")


def _text_frame(data: bytes, names: list[str] | None = None) -> pl.DataFrame:
    """Every column as text, lower-case names, an empty field null."""
    frame = pl.read_csv(data, has_header=names is None, new_columns=names, infer_schema_length=0)
    return _tidy(frame)


def _tidy(frame: pl.DataFrame) -> pl.DataFrame:
    frame = frame.rename({c: c.lower() for c in frame.columns})
    return frame.with_columns(pl.when(pl.col(pl.String) != "").then(pl.col(pl.String)).name.keep())


def _typed(data: bytes, table: Table, where: str, names: list[str] | None = None) -> pl.DataFrame:
    """Read one CSV with ``table``'s types.

    The integer columns are parsed as the file is read. A file with a value the parser refuses is read again as text,
    where the known ``STRAYS`` become null and a column holding any other text stays text, with a warning.
    """
    if not data or data.isspace():
        raise AssetFetchError(f"{where} has no CSV header or rows")
    ints: dict[str, Any] = dict.fromkeys(table.ints, pl.Int64)
    if names is None:
        header = _text(data.partition(b"\n")[0]).strip().split(",")
        ints = {c: pl.Int64 for c in header if c in ints}
    else:
        ints = {c: pl.Int64 for c in names if c in ints}
    try:
        frame = _tidy(
            pl.read_csv(data, has_header=names is None, new_columns=names, infer_schema_length=0, schema_overrides=ints)
        )
    except pl.exceptions.ComputeError:
        frame = _text_frame(_text(data).encode(), names)
    return _cast(frame, table, where)


def _cast(frame: pl.DataFrame, table: Table, where: str) -> pl.DataFrame:
    text = [c for c, t in frame.schema.items() if t == pl.String]
    ints = [c for c in table.ints if c in text]
    frame = frame.with_columns(pl.when(~pl.col(ints).is_in(STRAYS)).then(pl.col(ints)).name.keep()) if ints else frame
    frame = _rt._cast_ids_int64(frame, ints)
    if table.unknown is not None:
        known = [c for c in table.ints if frame.schema.get(c) == pl.Int64]
        frame = frame.with_columns(pl.when(pl.col(known) != table.unknown).then(pl.col(known)).name.keep())
    refused = [c for c in ints if frame.schema[c] != pl.Int64]
    for kind, columns in ((pl.Date, table.dates), (pl.Float64, table.floats)):
        for c in [c for c in columns if c in text]:
            # Retrosheet writes 0 for a first or last game it does not have.
            source = frame[c].set(frame[c] == "0", None) if kind == pl.Date else frame[c]
            parsed = (
                source.str.to_date(table.date_format, strict=False)
                if kind == pl.Date
                else source.cast(pl.Float64, strict=False)
            )
            if parsed.null_count() == source.null_count():
                frame = frame.with_columns(parsed.alias(c))
            else:
                refused.append(c)
    for c in [c for c in table.bools if c in text]:
        lowered = frame[c].str.to_lowercase()
        if lowered.is_in(["true", "false"]).fill_null(True).all():
            # A blank means no: the field was added after most games were entered.
            frame = frame.with_columns((lowered == "true").fill_null(False).alias(c))
        else:
            refused.append(c)
    frame = frame.with_columns(pl.col(c).str.to_lowercase() for c in table.lower if c in text)
    frame = frame.with_columns(pl.col(c).str.strip_chars() for c in table.padded if c in text)
    if refused:
        warnings.warn(
            f"{where}: columns {refused} hold values that do not fit their documented type; kept as text",
            SchemaDriftWarning,
            stacklevel=4,
        )
    return frame
