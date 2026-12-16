"""No committed test file carries personal account data: no Cloudflare-obfuscated e-mail, no personal address, no
logged-in account bar.

Scans every tracked file under ``tests/`` except the test modules themselves (``git ls-files``, no network; a ``.py``
file inside a ``fixtures`` folder is scanned). Three rules:

* A ``data-cfemail`` value (or ``/cdn-cgi/l/email-protection#<hex>`` link) is the logged-in account's e-mail,
  XOR-encoded and trivially reversible, so ANY value fails; ``REDACTED`` is the only allowed value. KenPom pages
  carried one until 2026-12-15.
* KenPom's "Logged in as:" bar names the account's favorite team and its subscription's expiry date, so anything but
  the redacted bar fails.
* Any e-mail-like string fails unless it is a public role or organization address a provider sends for every caller
  (``_ROLE_ADDRESSES``: a club's info@ / press@ / office@ inbox, NCAA's stats desk). A personal-looking address is
  redacted in its fixture (``REDACTED@<domain>``), never allowlisted.

Escapes are undone before matching (JSON and JS backslashes, HTML entities, percent-encoding, nested ones too), so an
address or attribute is caught however the fixture stores it. ``.gz`` files are scanned decompressed. The other binary
formats (``_BINARY``: parquet, rds, zip, ...) are NOT covered: their columns are compressed, so a byte scan cannot read
them. The 1,010 tracked parquet files were read column by column on 2026-12-15 and held none; check a new one by hand.
"""

from __future__ import annotations

import gzip
import json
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

# where a rule can apply, in any encoding, searched in the lower-cased bytes; only the text around a hit is unescaped
# and matched, which keeps the scan of ~200 MB to seconds
_CANDIDATES = (
    re.compile(rb"@|%(?:25)*40|&(?:amp;)*(?:#0*64|#x0*40|commat)|\\(?:u0040|x40)"),
    re.compile(rb"cfemail"),
    re.compile(rb"email-protection"),
    re.compile(rb"logged in as"),
)
_AROUND = 1000  # bytes kept on each side of a hit: longer than an address or KenPom's account bar, escaped
_ASCII_ESCAPE = re.compile(
    rb"\\+(?:u00|x)([2-7][0-9a-f])|%([2-7][0-9a-f])|&#x0*([2-7][0-9a-f])(?![0-9a-f]);?|&#0*([0-9]{2,3})(?![0-9]);?"
    rb"|&(quot|apos|amp|commat|period|num|sol|equals|lt|gt);",
    re.IGNORECASE,
)
_NAMED = {
    b"quot": b'"',
    b"apos": b"'",
    b"amp": b"&",
    b"commat": b"@",
    b"period": b".",
    b"num": b"#",
    b"sol": b"/",
    b"equals": b"=",
    b"lt": b"<",
    b"gt": b">",
}
# an attribute (``=``, quotes optional) or a JSON key (``:``)
_CFEMAIL = re.compile(
    rb"""data-cfemail["']?\s*[=:]\s*(?:"([^"]*)"|'([^']*)'|([^\s"'>]*))|/cdn-cgi/l/email-protection\#([0-9a-z]+)""",
    re.IGNORECASE,
)
_BAR = re.compile(rb"logged in as:", re.IGNORECASE)
_BAR_REDACTED = re.compile(
    rb'Logged in as: <a [^>]*data-cfemail="REDACTED"[^>]*>\[email[^<\]]{0,8}protected\]</a> \(REDACTED\)</span>\s*'
    rb'<span class="mobileHide">\|</span>\s*<a href="account\.php">Manage Account</a> \(REDACTED\)\s*<'
)
_EMAIL = re.compile(
    rb"(?<![A-Za-z0-9._%+\-])([A-Za-z0-9._%+-]{1,64})@"
    rb"([A-Za-z0-9\x80-\xff-]+(?:\.[A-Za-z0-9\x80-\xff-]+)*\.([A-Za-z]{2,24}))(?![A-Za-z0-9-])"
)
_NOT_A_TLD = {b"json", b"png", b"jpg", b"jpeg", b"gif", b"svg", b"webp", b"js", b"css", b"html", b"htm", b"xml", b"csv"}
_BINARY = (".parquet", ".rds", ".rda", ".zip", ".xz", ".bz2", ".feather", ".arrow", ".pkl", ".npz", ".ubj", ".bin")

_HOW_TO_FIX = (
    'Redact it in the fixture: replace a data-cfemail value with REDACTED (data-cfemail="REDACTED"; for a JSON-'
    'string page, data-cfemail=\\"REDACTED\\"), and a personal address with REDACTED@<its domain>. Re-run the test '
    "that reads the fixture (parsers ignore both). In KenPom's logged-in bar, write (REDACTED) for the favorite-team "
    "and the expiry parentheses, as the other tests/fixtures/kenpom pages do. Only a provider's public role inbox (info@, press@, office@ on its "
    "own domain) may be added to _ROLE_ADDRESSES in tests/test_fixture_privacy.py, with a comment saying where it "
    "appears."
)


def _tracked() -> List[str]:
    out = subprocess.run(
        ["git", "ls-files", "-z", "--", "tests"],
        cwd=ROOT,
        capture_output=True,
        check=True,
    ).stdout
    paths = [p.decode("utf-8") for p in out.split(b"\0") if p]
    return [p for p in paths if not p.endswith(".py") or "/fixtures/" in p]


def _read(path: str) -> bytes:
    data = (ROOT / path).read_bytes()
    if path.endswith(".gz"):
        try:
            return gzip.decompress(data)
        except OSError:
            return data
    return data


def _unescape_one(m: re.Match) -> bytes:
    named = m.group(5)
    if named:
        return _NAMED[named.lower()]
    hexval = m.group(1) or m.group(2) or m.group(3)
    code = int(hexval, 16) if hexval else int(m.group(4))
    return bytes([code]) if 32 <= code < 127 else m.group(0)


def _unescape(data: bytes) -> bytes:
    """``data`` with its escapes undone, layer by layer (JSON inside JSON, ``&amp;#64;``, ``%2540``).

    Every replacement is shorter than what it replaces, so the loop ends."""
    while True:
        out = _ASCII_ESCAPE.sub(_unescape_one, data)
        out = re.sub(rb"\\+[nrtbf]", b" ", out).replace(b"\\", b"")
        if out == data:
            return out
        data = out


def _plain(data: bytes) -> bytes:
    """The unescaped text around every place in ``data`` a rule can apply, one passage per line."""
    low = data.lower()
    passages: List[List[int]] = []
    for at in sorted(m.start() for c in _CANDIDATES for m in c.finditer(low)):
        if passages and at - _AROUND <= passages[-1][1]:
            passages[-1][1] = at + _AROUND
        else:
            passages.append([max(0, at - _AROUND), at + _AROUND])
    return b"\n".join(_unescape(data[start:end]) for start, end in passages)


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
            value = next(g for g in m.groups() if g is not None).decode("latin-1")
            if value == "REDACTED":
                continue
            kind = "decodes to an e-mail address (not shown)" if _decodes_to_email(value) else "is not REDACTED"
            out.append(f"{path}: a Cloudflare-obfuscated e-mail value {kind}")
    return out


def account_bar_hits(files: Dict[str, bytes]) -> List[str]:
    return [
        f"{path}: KenPom's logged-in account bar is not redacted"
        for path, data in files.items()
        for m in _BAR.finditer(data)
        if not _BAR_REDACTED.match(data, m.start())
    ]


def email_hits(files: Dict[str, bytes]) -> List[str]:
    out = []
    for path, data in files.items():
        for m in _EMAIL.finditer(data):
            if m.group(3).lower() in _NOT_A_TLD:
                continue
            local, domain = m.group(1).decode("latin-1").lower(), m.group(2).decode("latin-1").lower()
            if local == "redacted" or f"{local}@{domain}" in _ROLE_ADDRESSES:
                continue
            # a domain can name a person too (jane-doe.com), so only its first letter is shown
            out.append(f"{path}: an e-mail address (not shown) at a domain starting with {domain[:1]!r}")
    return out


def _scan(paths: Iterable[str]) -> Dict[str, bytes]:
    return {p: _plain(_read(p)) for p in paths if not p.endswith(_BINARY) and (ROOT / p).is_file()}


@pytest.fixture(scope="module")
def tracked() -> Dict[str, bytes]:
    return _scan(_tracked())


def test_the_scan_reads_the_whole_test_tree(tracked):
    """An empty or narrowed file list would pass every rule below (4,500+ files on 2026-12-15)."""
    assert len(tracked) >= 4000
    assert {"tests/fixtures/kenpom/team.json", "tests/README.md"} <= set(tracked)


def test_no_fixture_carries_a_cloudflare_obfuscated_email(tracked):
    hits = cfemail_hits(tracked)
    assert not hits, "\n".join([*hits, _HOW_TO_FIX])


def test_no_fixture_carries_the_logged_in_account_bar(tracked):
    hits = account_bar_hits(tracked)
    assert not hits, "\n".join([*hits, _HOW_TO_FIX])


def test_no_fixture_carries_a_personal_email(tracked):
    hits = email_hits(tracked)
    assert not hits, "\n".join([*sorted(set(hits)), _HOW_TO_FIX])


def _planted(body: bytes) -> Tuple[List[str], List[str]]:
    files = {"tests/fixtures/x/planted.html": _plain(body)}
    return cfemail_hits(files), email_hits(files)


_PLANT_CF = (bytes([0x42]) + bytes(b ^ 0x42 for b in b"someone@example.org")).hex().encode()


@pytest.mark.parametrize(
    "form",
    [
        b'<a class="__cf_email__" data-cfemail="%s">[email&#160;protected]</a>',
        b"<a data-cfemail='%s'>x</a>",
        b'<a DATA-CFEMAIL="%s">x</a>',
        b"<a data-cfemail=%s>x</a>",
        b'<a data-cfemail = "%s">x</a>',
        b'"<a data-cfemail=\\"%s\\">x</a>"',  # a JSON-string page
        b'"<a data-cfemail=\\\\\\"%s\\\\\\">x</a>"',  # JSON inside JSON
        b"data-cfemail=&quot;%s&quot;",
        b"data-cfemail=&amp;quot;%s&amp;quot;",
        b'"data-cfemail=\\u0022%s\\u0022"',
        b'{"data-cfemail": "%s"}',
        b'<a href="/cdn-cgi/l/email-protection#%s">x</a>',
        b'"\\/cdn-cgi\\/l\\/email-protection#%s"',
        b"u=%%2Fcdn-cgi%%2Fl%%2Femail-protection%%23%s",
    ],
)
def test_the_cfemail_guard_fires_in_every_encoding(form):
    cf, _ = _planted(form % _PLANT_CF)
    assert cf == [
        "tests/fixtures/x/planted.html: a Cloudflare-obfuscated e-mail value decodes to an e-mail address (not shown)"
    ]
    assert _planted(form % b"REDACTED") == ([], [])


@pytest.mark.parametrize(
    "form",
    [
        b'{"contact": "jane.doe@%s"}',
        b'{"contact": "jane.doe%%40%s"}',
        b'{"contact": "jane.doe%%2540%s"}',
        b"<p>jane.doe&#64;%s</p>",
        b"<p>jane.doe&#x40;%s</p>",
        b"<p>jane.doe&amp;#064;%s</p>",
        b"<p>jane.doe&commat;%s</p>",
        b'{"contact": "jane.doe\\u0040%s"}',
        b'{"contact": "jane.doe\\\\u0040%s"}',
        b"var c = 'jane.doe\\x40%s';",
        b"https://x.test/signup?email=jane.doe@%s",
        b"https://x.test/u/jane.doe@%s",
        b'"first line\\njane.doe@%s"',
        b"aGVsbG8gd29ybGQvaGVsbG8rd29ybGQ= jane.doe@%s",
    ],
)
def test_the_email_guard_fires_in_every_encoding(form):
    _, em = _planted(form % b"jane-doe.example.se")
    # the message names the file and one letter: neither the address nor a domain that names a person
    assert em == ["tests/fixtures/x/planted.html: an e-mail address (not shown) at a domain starting with 'j'"]
    assert _planted((form % b"club.example.se").replace(b"jane.doe", b"REDACTED")) == ([], [])


def test_the_guards_leave_allowed_forms_alone():
    assert _planted(b'{"c": "info@brynas.se", "d": "mailto:info%40brynas.se", "e": "x\\ninfo@brynas.se"}') == ([], [])
    assert _planted(b'"logo": "team@2x.png", "js": "/npm/swiper@8/swiper.min.js", "b": "aGVsbG8/d29y+bGQ="') == ([], [])


_REDACTED_BAR = (
    b'<span class="mobileHide"> Logged in as: <a href="/cdn-cgi/l/email-protection" class="__cf_email__" '
    b'data-cfemail="REDACTED">[email&#160;protected]</a> (REDACTED)</span> <span class="mobileHide">|</span> '
    b'<a href="account.php">Manage Account</a> (REDACTED)\n    <!-- new navigation bar -->'
)


@pytest.mark.parametrize(
    ("old", "new"),
    [
        (b"</a> (REDACTED)</span>", b'</a> (<a href="team.php?team=Some+Team">Some Team</a>)</span>'),
        (b"Account</a> (REDACTED)", b"Account</a> (expires 1/2/30)"),
        (b"Account</a> (REDACTED)", b"Account</a> (REDACTED) expires 1/2/30"),
        (b"</a> (REDACTED)</span>", b"</a></span>"),  # an unknown bar fails until someone looks at it
    ],
)
def test_the_account_bar_guard_fires_on_an_unredacted_bar(old, new):
    def hits(body: bytes) -> List[str]:
        return account_bar_hits({"planted.html": _plain(body)})

    as_json = json.dumps(_REDACTED_BAR.decode()).encode()
    assert hits(_REDACTED_BAR) == hits(as_json) == []
    assert _REDACTED_BAR.count(old) == 1
    planted = _REDACTED_BAR.replace(old, new)
    for body in (planted, json.dumps(planted.decode()).encode()):
        assert hits(body) == ["planted.html: KenPom's logged-in account bar is not redacted"]
