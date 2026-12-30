"""Point reads from Google's ARCO-ERA5 Zarr store, two ranged GETs per variable and hour, no new dependency.

The store (``gs://gcp-public-data-arco-era5/ar/full_37-1h-0p25deg-chunk-1.zarr-v3``, anonymous HTTPS)
keeps each variable as one chunk per hour: the whole 0.25-degree globe (721 x 1440 float32, latitude
90 to -90, longitude 0 to 359.75), compressed with blosc1 / LZ4 and byte shuffle. A blosc1 frame is a
16-byte header, a table of block offsets, then independently compressed blocks (512 KiB here, about
91 latitude rows), so the block holding one grid cell can be fetched and decoded on its own:

1. GET the header and offset table (a few hundred bytes).
2. GET the one block that holds the cell, LZ4-decompress its byte-plane streams and read the cell's
   four bytes back out of the shuffle.

Only what this store uses is decoded (blosc1, LZ4, byte shuffle, split or unsplit blocks); anything else
raises :class:`~sportsdataverse.errors.AssetFetchError` rather than guess. ``hours since 1900-01-01`` is
the chunk index along time (the store's own ``time`` attributes).
"""

from __future__ import annotations

import datetime as dt
import math
import struct
from typing import Final

from sportsdataverse._codegen_runtime import _check_response, _transport_errors, _where
from sportsdataverse.dl_utils import download
from sportsdataverse.errors import AssetFetchError, NoDataError

ARCO_ERA5_URL: Final = "https://storage.googleapis.com/gcp-public-data-arco-era5/ar/full_37-1h-0p25deg-chunk-1.zarr-v3"
_EPOCH: Final = dt.datetime(1900, 1, 1, tzinfo=dt.timezone.utc)
_NLAT: Final = 721
_NLON: Final = 1440
_STEP: Final = 0.25
_HEADER_BYTES: Final = 16
#: Bytes fetched for the header and offset table: room for 64 blocks (this store has 8 per chunk).
_HEAD_FETCH: Final = _HEADER_BYTES + 4 * 64

# blosc1 header flag bits (c-blosc ``blosc.h``); the top three bits are the codec, 1 = LZ4.
_DOSHUFFLE: Final = 0x01
_MEMCPYED: Final = 0x02
_DOBITSHUFFLE: Final = 0x04
_RESERVED: Final = 0x08
_NOSPLIT: Final = 0x10
_LZ4: Final = 1


def grid_cell(lat: float, lon: float) -> tuple[int, int, float, float]:
    """Nearest ERA5 0.25-degree cell: (row, column, cell latitude, cell longitude in -180..180)."""
    row = min(_NLAT - 1, max(0, math.floor((90.0 - lat) / _STEP + 0.5)))  # half rounds up, never to even
    col = math.floor((lon % 360.0) / _STEP + 0.5) % _NLON
    cell_lon = col * _STEP
    return row, col, 90.0 - row * _STEP, cell_lon - 360.0 if cell_lon > 180.0 else cell_lon


def hour_index(when: dt.datetime) -> int:
    """The store's time chunk for a UTC hour (``hours since 1900-01-01``)."""
    return int((when - _EPOCH).total_seconds() // 3600)


def chunk_url(variable: str, when: dt.datetime) -> str:
    return f"{ARCO_ERA5_URL}/{variable}/{hour_index(when)}.0.0"


def _range_get(url: str, first: int, last: int) -> bytes:
    """Bytes ``first``..``last`` (inclusive) of ``url``. Never cached: the cache key ignores headers."""
    try:
        with _transport_errors(url):
            resp = download(url=url, headers={"Range": f"bytes={first}-{last}"}, cache_ttl=0)
    except NoDataError as exc:  # a missing hour chunk: past the store's end, or the layout moved
        raise AssetFetchError(f"{_where(url)} answered HTTP 404: no ERA5 chunk for that hour") from exc
    _check_response(resp, url)
    body: bytes = resp.content
    if getattr(resp, "status_code", 206) == 200:  # a server that ignored Range sent the whole object
        body = body[first : last + 1]
    if len(body) != last - first + 1 and not (first == 0 and len(body) >= _HEADER_BYTES):
        raise AssetFetchError(f"{_where(url)} answered {len(body)} bytes for range {first}-{last}")
    return body


def _lz4_length(src: bytes, i: int, base: int) -> tuple[int, int]:
    """An LZ4 length whose 4-bit field read 15: add bytes until one is not 255. Returns (length, next i)."""
    if base != 15:
        return base, i
    while True:
        extra = src[i]
        i += 1
        base += extra
        if extra != 255:
            return base, i


def lz4_block(src: bytes, size: int, stop: int | None = None) -> bytes:
    """Decompress one LZ4 *block* (no frame header) that expands to exactly ``size`` bytes.

    With ``stop``, decoding ends as soon as more than ``stop`` bytes are out (a prefix is returned);
    without it the whole block is decoded and its length checked.
    """
    out = bytearray()
    i, n = 0, len(src)
    while i < n and (stop is None or len(out) <= stop):
        token = src[i]
        literal, i = _lz4_length(src, i + 1, token >> 4)
        out += src[i : i + literal]
        i += literal
        if i >= n:  # the last sequence carries literals only
            break
        offset = src[i] | (src[i + 1] << 8)
        if offset == 0 or offset > len(out):
            raise AssetFetchError(f"corrupt LZ4 block: match offset {offset} at output {len(out)}")
        match, i = _lz4_length(src, i + 2, token & 15)
        match += 4
        begin = len(out) - offset
        if offset >= match:
            out += out[begin : begin + match]
        else:  # overlapping copy: the pattern repeats
            out += (bytes(out[begin:]) * (match // offset + 1))[:match]
    if stop is None and len(out) != size:
        raise AssetFetchError(f"corrupt LZ4 block: decoded {len(out)} bytes, expected {size}")
    return bytes(out)


def _header(head: bytes, url: str) -> tuple[int, int, int, int, int]:
    """(flags, typesize, nbytes, blocksize, cbytes) of a blosc1 frame, refusing what is not decoded here."""
    version, _, flags, typesize = head[0], head[1], head[2], head[3]
    nbytes, blocksize, cbytes = struct.unpack("<III", head[4:16])
    if version not in (1, 2) or typesize != 4 or blocksize == 0:
        raise AssetFetchError(f"{_where(url)}: not a float32 blosc1 chunk (version {version}, typesize {typesize})")
    if flags & (_DOBITSHUFFLE | _RESERVED) or (not flags & _MEMCPYED and flags >> 5 != _LZ4):
        raise AssetFetchError(f"{_where(url)}: blosc flags {flags:#04x} use a codec this reader does not decode")
    return flags, typesize, nbytes, blocksize, cbytes


def _streams(raw: bytes, flags: int, typesize: int, size: int, last: bool) -> list[tuple[bytes, int]]:
    """A block's compressed streams with their decoded size. c-blosc 1 splits a block into one stream
    per byte plane unless the frame says not to or it is the short (leftover) last block."""
    nstreams = 1 if flags & _NOSPLIT or last else typesize
    part = size // nstreams
    streams, pos = [], 0
    for _ in range(nstreams):
        (clen,) = struct.unpack("<i", raw[pos : pos + 4])
        if clen <= 0 or pos + 4 + clen > len(raw):
            raise struct.error("invalid blosc stream length")
        streams.append((raw[pos + 4 : pos + 4 + clen], part))
        pos += 4 + clen
    return streams


def _decode_block(raw: bytes, flags: int, typesize: int, size: int, url: str, *, last: bool = False) -> bytes:
    """One whole blosc1 block back to its ``size`` (still shuffled) bytes."""
    try:
        out = b"".join(s if len(s) == n else lz4_block(s, n) for s, n in _streams(raw, flags, typesize, size, last))
    except (IndexError, struct.error) as exc:
        raise AssetFetchError(f"{_where(url)}: truncated blosc block") from exc
    if len(out) != size:
        raise AssetFetchError(f"{_where(url)}: block decoded to {len(out)} bytes, expected {size}")
    return out


def _cell_bytes(raw: bytes, flags: int, typesize: int, size: int, at: int, last: bool, url: str) -> bytes:
    """The ``typesize`` bytes of the element at byte ``at`` of a block, decoding no further than needed."""
    k = at // typesize
    per = size // typesize
    try:
        streams = _streams(raw, flags, typesize, size, last)
        if flags & _DOSHUFFLE and len(streams) == typesize:  # one stream per byte plane: byte k of each
            planes = [s if len(s) == n else lz4_block(s, n, stop=k) for s, n in streams]
            return bytes(plane[k] for plane in planes)
        data = _decode_block(raw, flags, typesize, size, url, last=last)
    except (IndexError, struct.error) as exc:
        raise AssetFetchError(f"{_where(url)}: truncated blosc block") from exc
    if flags & _DOSHUFFLE:  # byte p of element k sits at p * per + k
        return bytes(data[p * per + k] for p in range(typesize))
    return data[at : at + typesize]


def read_cell(variable: str, when: dt.datetime, row: int, col: int) -> float | None:
    """One grid cell of one variable at one UTC hour; ``None`` where the store holds NaN."""
    url = chunk_url(variable, when)
    head = _range_get(url, 0, _HEAD_FETCH - 1)
    flags, typesize, nbytes, blocksize, cbytes = _header(head, url)
    if nbytes != _NLAT * _NLON * typesize:
        raise AssetFetchError(f"{_where(url)}: chunk holds {nbytes} bytes, not one 721 x 1440 float32 grid")
    byte_pos = (row * _NLON + col) * typesize
    if flags & _MEMCPYED:  # stored raw right after the header
        value = _range_get(url, _HEADER_BYTES + byte_pos, _HEADER_BYTES + byte_pos + typesize - 1)
    else:
        nblocks = -(-nbytes // blocksize)
        if _HEADER_BYTES + 4 * nblocks > len(head):
            raise AssetFetchError(f"{_where(url)}: {nblocks} blocks, more than this reader fetches offsets for")
        offsets = struct.unpack(f"<{nblocks}i", head[_HEADER_BYTES : _HEADER_BYTES + 4 * nblocks])
        block = byte_pos // blocksize
        # blocks need not sit on disk in index order: the block ends where the next one (or the frame) starts
        end = min(o for o in (*offsets, cbytes) if o > offsets[block])
        size = min(blocksize, nbytes - block * blocksize)
        last = block == nblocks - 1 and nbytes % blocksize != 0
        raw = _range_get(url, offsets[block], end - 1)
        value = _cell_bytes(raw, flags, typesize, size, byte_pos - block * blocksize, last, url)
    (out,) = struct.unpack("<f", value)
    return None if math.isnan(out) else float(out)
