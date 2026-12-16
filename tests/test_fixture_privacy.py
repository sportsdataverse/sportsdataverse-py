"""No committed fixture carries personal account data: no Cloudflare-obfuscated e-mail, no personal address.

Scans every tracked file under ``tests/**/fixtures/**`` and ``tests/cassettes/**`` (``git ls-files``, no network).
Two rules:

* A ``data-cfemail`` value (or ``/cdn-cgi/l/email-protection#<hex>`` link) is the logged-in account's e-mail,
  XOR-encoded and trivially reversible, so ANY value fails; ``REDACTED`` is the only allowed value. KenPom pages
  carried one until 2026-12-15.
* Any e-mail-like string fails unless it is a public role or organization address a provider sends for every caller
  (``_ROLE_ADDRESSES``: a club's info@ / press@ / office@ inbox, NCAA's stats desk). A personal-looking address is
  redacted in its fixture (``REDACTED@<domain>``), never allowlisted.

``.gz`` files are scanned decompressed. Other binaries (parquet, rds, zip) hold compressed columns a byte scan cannot
read, so they are skipped; their producers' text sources are the fixtures scanned here.
"""

from __future__ import annotations

import gzip
import re
import subprocess
from pathlib import Path
from typing import Dict, Iterable, List, Tuple

import pytest

ROOT = Path(__file__).resolve().parents[1]
pytestmark = pytest.mark.guard

#: Public role / organization inboxes providers publish for every visitor (2026-12-15 scan of the tracked fixtures:
#: 458 e-mail-like strings, 24 role addresses below, 11 personal addresses redacted, 6 false hits in binaries).
_ROLE_ADDRESSES = frozenset(
    {
        "ncaastats@ncaa.org",  # NCAA stats desk footer on stats.ncaa.org pages
        "ncaa_stats@ncaa.org",
        "support@espncustomercare.com",  # ESPN customer care, in an ESPN summary payload
        "vhl@fhr.ru",  # the VHL league office (FHR) on a game report
        "sekretar@spartak.ru",  # Spartak's secretariat, KHL team card
        "office@hifk.fi",  # Liiga club offices
        "jypliiga@jypliiga.fi",
        "toimisto@kiekko-espoo.fi",
        "info@brynas.se",  # SHL club general inboxes
        "info@hv71.se",
        "info@lhc.eu",
        "info@luleahockey.se",
        "info@malmoredhawks.com",
        "info@moraik.se",
        "info@orebrohockey.se",
        "info@roglebk.se",
        "info@skellefteaaik.se",
        "info@vik.se",
        "ackreditering@difhockey.se",  # press accreditation desk
        "kontakt@frolundahockey.com",
        "kundcenter@farjestadsbk.se",
        "huvudsektion@timraik.se",  # the club's main-section office
        "kansli@vaxjolakers.se",
        "press@vaxjolakers.se",
    }
)

_CFEMAIL = re.compile(rb'data-cfemail=\\?["\']([^"\'\\]*)\\?["\']|/cdn-cgi/l/email-protection#([0-9A-Fa-f]+)')
_EMAIL = re.compile(
    rb"(?<![A-Za-z0-9._%+\-/=])([A-Za-z0-9._%+-]{1,64})@([A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.([A-Za-z]{2,24}))"
    rb"(?![A-Za-z0-9-])"
)
_NOT_A_TLD = {b"json", b"png", b"jpg", b"jpeg", b"gif", b"svg", b"webp", b"js", b"css", b"html", b"htm", b"xml", b"csv"}
_BINARY = (".parquet", ".rds", ".rda", ".zip", ".xz", ".bz2", ".feather", ".arrow", ".pkl", ".npz", ".ubj", ".bin")

_HOW_TO_FIX = (
    'Redact it in the fixture: replace a data-cfemail value with REDACTED (data-cfemail="REDACTED"; for a JSON-'
    'string page, data-cfemail=\\"REDACTED\\"), and a personal address with REDACTED@<its domain>. Re-run the test '
    "that reads the fixture (parsers ignore both). Only a provider's public role inbox (info@, press@, office@ on its "
    "own domain) may be added to _ROLE_ADDRESSES in tests/test_fixture_privacy.py, with a comment saying where it "
    "appears."
)


def _tracked() -> List[str]:
    out = subprocess.run(
        ["git", "ls-files", "-z", "--", ":(glob)tests/**/fixtures/**", "tests/cassettes"],
        cwd=ROOT,
        capture_output=True,
        check=True,
    ).stdout
    return [p.decode("utf-8") for p in out.split(b"\0") if p]


def _read(path: str) -> bytes:
    data = (ROOT / path).read_bytes()
    if path.endswith(".gz"):
        try:
            return gzip.decompress(data)
        except OSError:
            return data
    return data


def _decodes_to_email(hexval: str) -> bool:
    """Whether a Cloudflare ``data-cfemail`` value XOR-decodes to an address (never returns the address)."""
    try:
        raw = bytes.fromhex(hexval)
    except ValueError:
        return False
    if len(raw) < 2:
        return False
    plain = bytes(b ^ raw[0] for b in raw[1:])
    return b"@" in plain


def cfemail_hits(files: Dict[str, bytes]) -> List[str]:
    out = []
    for path, data in files.items():
        for m in _CFEMAIL.finditer(data):
            value = (m.group(1) if m.group(1) is not None else m.group(2)).decode("latin-1")
            if value == "REDACTED":
                continue
            kind = "decodes to an e-mail address (not shown)" if _decodes_to_email(value) else "is not REDACTED"
            out.append(f"{path}: a Cloudflare-obfuscated e-mail value {kind}")
    return out


def email_hits(files: Dict[str, bytes]) -> List[str]:
    out = []
    for path, data in files.items():
        for m in _EMAIL.finditer(data):
            if m.group(3).lower() in _NOT_A_TLD:
                continue
            local, domain = m.group(1).decode("latin-1").lower(), m.group(2).decode("latin-1").lower()
            if local == "redacted" or f"{local}@{domain}" in _ROLE_ADDRESSES:
                continue
            out.append(f"{path}: an e-mail address at {domain} ({local[:1]}...)")
    return out


def _scan(paths: Iterable[str]) -> Dict[str, bytes]:
    return {p: _read(p) for p in paths if not p.endswith(_BINARY) and (ROOT / p).is_file()}


@pytest.fixture(scope="module")
def tracked() -> Dict[str, bytes]:
    return _scan(_tracked())


def test_no_fixture_carries_a_cloudflare_obfuscated_email(tracked):
    hits = cfemail_hits(tracked)
    assert not hits, "\n".join([*hits, _HOW_TO_FIX])


def test_no_fixture_carries_a_personal_email(tracked):
    hits = email_hits(tracked)
    assert not hits, "\n".join([*sorted(set(hits)), _HOW_TO_FIX])


def _planted(body: bytes) -> Tuple[List[str], List[str]]:
    files = {"tests/fixtures/x/planted.html": body}
    return cfemail_hits(files), email_hits(files)


def test_the_guards_fire_on_planted_data():
    """The scan is seen to fail: a planted cfemail value and a planted personal address are caught, the allowed
    forms are not, and the message never echoes the address."""
    plant_cf = bytes([0x42]) + bytes(b ^ 0x42 for b in b"someone@example.org")
    cf, _ = _planted(
        b'<a class="__cf_email__" data-cfemail="' + plant_cf.hex().encode() + b'">[email&#160;protected]</a>'
    )
    assert len(cf) == 1 and "decodes to an e-mail address (not shown)" in cf[0] and "someone" not in cf[0]
    cf, _ = _planted(b'"<a data-cfemail=\\"' + plant_cf.hex().encode() + b'\\">x</a>"')  # a JSON-string page
    assert len(cf) == 1
    _, em = _planted(b'{"contact": "jane.doe@club.example.se"}')
    assert len(em) == 1 and "club.example.se" in em[0] and "jane.doe" not in em[0]
    assert _planted(b'data-cfemail="REDACTED" {"contact": "REDACTED@club.example.se", "c": "info@brynas.se"}') == (
        [],
        [],
    )
    assert _planted(b'"logo": "team@2x.png", "u": "/a+b@c.de"') == ([], [])  # an image name, a base64-ish run
