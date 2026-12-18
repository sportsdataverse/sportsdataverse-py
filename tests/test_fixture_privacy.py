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
address or attribute is caught however the fixture stores it; addresses are also matched in the text as stored, so
undoing an escape can only add a hit. ``.gz`` files are scanned decompressed and UTF-16 files decoded. The other binary
formats (``_BINARY``: parquet, rds, zip, pdf, ...) are NOT covered: their content is compressed, so a byte scan cannot
read it. The 1,010 tracked parquet files were read column by column on 2026-12-15 and held none; check a new one by hand.
"""

from __future__ import annotations

import codecs
import gzip
import json
import re
import subprocess
import zlib
from pathlib import Path
from typing import Dict, Iterable, List, Tuple

import pytest
from _pytest._io.saferepr import saferepr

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
# and matched, which keeps the scan of about 450 MB (decompressed) to seconds
_CANDIDATES = (
    re.compile(rb"@|%(?:25)*40|&(?:#0*64|#x0*40|commat)|\\(?:u0040|x40)"),
    # an escaped ``&``, ``#``, ``%`` or ``\`` that can start a nested ``@``: ``&amp;#64;``, ``%26%2364%3B``, ``%5Cu0040``
    re.compile(
        rb"(?:&(?:amp|num|percnt|bsol|#0*(?:3[578]|92)|#x0*(?:2[356]|5c));?|%(?:25)*(?:2[356]|5c)"
        rb"|\\(?:u00|x)(?:2[356]|5c))[#&;%\\0-9a-z]{0,24}?(?:64|40|commat)"
    ),
    re.compile(rb"cfemail"),
    re.compile(rb"email-protection"),
    re.compile(rb"logged in as"),
    re.compile(rb"manage account"),
)
_AROUND = 1000  # bytes kept on each side of a hit: longer than an address or KenPom's account bar, escaped
_ESCAPE = re.compile(
    r"\\+(?:u([0-9a-f]{4})|x([0-9a-f]{2}))|%([2-7][0-9a-f]|0[9ad])|&#x0*([0-9a-f]{2,4})(?![0-9a-f]);?"
    r"|&#0*([0-9]{2,5})(?![0-9]);?|&(quot|apos|amp|commat|period|num|percnt|bsol|sol|equals|lt|gt);",
    re.IGNORECASE,
)
_NAMED = {
    "quot": '"',
    "apos": "'",
    "amp": "&",
    "commat": "@",
    "period": ".",
    "num": "#",
    "percnt": "%",
    "bsol": "\\",
    "sol": "/",
    "equals": "=",
    "lt": "<",
    "gt": ">",
}
# an attribute (``=``, quotes optional) or a JSON key (``:``), the link form, then any long hex run shortly after the name
_CFEMAIL = re.compile(
    r"""data-cfemail["']?\s*[=:]\s*(?:"([^"]*)"|'([^']*)'|([^\s"'>]*))|cdn-cgi/l/email-protection\#([0-9a-z]+)"""
    r"""|cfemail[^<>]{0,40}?(?<![0-9a-z])([0-9a-f]{12,})""",
    re.IGNORECASE,
)
_BAR = re.compile(r"logged in as:", re.IGNORECASE)
_BAR_REDACTED = re.compile(
    r'Logged in as: <a [^>]*data-cfemail="REDACTED"[^>]*>\[email[^<\]]{0,8}protected\]</a> \(REDACTED\)</span>\s*'
    r'<span class="mobileHide">\|</span>\s*<a href="account\.php">Manage Account</a> \(REDACTED\)\s*<'
)
# the expiry date on its own, should the bar's first half be cut or reworded
_EXPIRY = re.compile(r"account\.php[^<>]{0,20}>\s*Manage Account\s*</a>\s*\((?!REDACTED\))", re.IGNORECASE)
# letters of any alphabet; U+FFFD is an undecodable byte, kept in the local part so it cannot pass as a role address
_EMAIL = re.compile(
    r"(?<![\w\ufffd.%+\-])([\w\ufffd.%+\-]{1,64})@"
    r"([^\W_](?:[^\W_]|-)*(?:\.(?:[^\W_]|-)+)*\.(xn--[a-z0-9-]{2,59}|[^\W\d_]{2,24}))(?!-?[^\W_])",
    re.IGNORECASE,
)
# an escape's tail or a percent escape at the head of a local part matched in the stored text (``\ninfo@``, ``%3Ainfo@``)
_ESCAPE_TAIL = re.compile(r"(?:u[0-9a-f]{4}|x[0-9a-f]{2}|[nrtbf])", re.IGNORECASE)
_TO_LAST_PERCENT = re.compile(r".*%[0-9a-f]{2}", re.IGNORECASE)
_NOT_A_TLD = {"json", "png", "jpg", "jpeg", "gif", "svg", "webp", "js", "css", "html", "htm", "xml", "csv"}
_BINARY = (
    ".parquet",
    ".rds",
    ".rda",
    ".zip",
    ".xz",
    ".bz2",
    ".feather",
    ".arrow",
    ".pkl",
    ".npz",
    ".ubj",
    ".bin",
    ".pdf",
)

_HOW_TO_FIX = (
    'Redact it in the fixture: replace a data-cfemail value with REDACTED (data-cfemail="REDACTED"; for a JSON-'
    'string page, data-cfemail=\\"REDACTED\\"), and a personal address with REDACTED@<its domain>. Re-run the test '
    "that reads the fixture (parsers ignore both). In KenPom's logged-in bar, write (REDACTED) for the favorite-team "
    "and the expiry parentheses, as the other tests/fixtures/kenpom pages do. Only a provider's public role inbox "
    "(info@, press@, office@ on its own domain) may be added to _ROLE_ADDRESSES in tests/test_fixture_privacy.py, with a comment saying where it "
    "appears."
)


class _Files(Dict[str, str]):
    """``{path: text}`` whose repr holds no content: pytest prints a failing test's arguments."""

    def __repr__(self) -> str:
        return f"<{len(self)} files>"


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
            data = gzip.decompress(data)
        except (OSError, EOFError, zlib.error):  # not gzip, cut short or corrupt: scan the bytes as they are
            pass
    if data.startswith((codecs.BOM_UTF16_LE, codecs.BOM_UTF16_BE)):
        data = data.decode("utf-16", "replace").encode("utf-8")
    return data


def _unescape_one(m: re.Match) -> str:
    if m.group(6):
        return _NAMED[m.group(6).lower()]
    code = int(m.group(5)) if m.group(5) else int(next(g for g in m.groups()[:4] if g), 16)
    char = chr(code)
    # a letter stays a letter (\u00e5info@ is not info@); a control, space or dash separates, as it does on the page
    return char if 32 <= code < 127 or char.isalnum() else " "


def _unescape(text: str) -> str:
    """``text`` with its escapes undone, layer by layer (JSON inside JSON, ``&amp;#64;``, ``%5Cu0040``).

    The other backslashes go only once no escape is left, since a decoded one can start the next layer. Every
    replacement is shorter than what it replaces, so the loop ends."""
    while True:
        out = _ESCAPE.sub(_unescape_one, text)
        if out == text:
            out = re.sub(r"\\+[nrtbf]", " ", text).replace("\\", "")
        if out == text:
            return out
        text = out


def _stored_addresses(text: str) -> List[str]:
    """The addresses ``text`` shows before any unescaping, without the escape their local part may start with."""
    out = []
    for m in _EMAIL.finditer(text):
        local = m.group(1)
        if text[: m.start()].endswith("\\"):
            local = _ESCAPE_TAIL.sub("", local, count=1) if _ESCAPE_TAIL.match(local) else local
        out.append(f"{_TO_LAST_PERCENT.sub('', local) or m.group(1)}@{m.group(2)}")
    return out


def _plain(data: bytes) -> str:
    """The unescaped text around every place in ``data`` a rule can apply, then the addresses it shows as stored."""
    low = data.lower()
    passages: List[List[int]] = []
    for at in sorted(m.start() for c in _CANDIDATES for m in c.finditer(low)):
        if passages and at - _AROUND <= passages[-1][1]:
            passages[-1][1] = at + _AROUND
        else:
            passages.append([max(0, at - _AROUND), at + _AROUND])
    stored = [data[start:end].decode("utf-8", "replace") for start, end in passages]
    return "\n".join(line for text in stored for line in (_unescape(text), *_stored_addresses(text)))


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


def cfemail_hits(files: Dict[str, str]) -> List[str]:
    out = []
    for path, data in files.items():
        for m in _CFEMAIL.finditer(data):
            value = next(g for g in m.groups() if g is not None)
            if value == "REDACTED":
                continue
            kind = "decodes to an e-mail address (not shown)" if _decodes_to_email(value) else "is not REDACTED"
            out.append(f"{path}: a Cloudflare-obfuscated e-mail value {kind}")
    return out


def account_bar_hits(files: Dict[str, str]) -> List[str]:
    return [
        f"{path}: KenPom's logged-in account bar is not redacted"
        for path, text in files.items()
        if _EXPIRY.search(text) or any(not _BAR_REDACTED.match(text, m.start()) for m in _BAR.finditer(text))
    ]


def email_hits(files: Dict[str, str]) -> List[str]:
    out = []
    for path, data in files.items():
        for m in _EMAIL.finditer(data):
            if m.group(3).lower() in _NOT_A_TLD:
                continue
            local, domain = m.group(1).lower(), m.group(2).lower()
            if local == "redacted" or f"{local}@{domain}" in _ROLE_ADDRESSES:
                continue
            # a domain can name a person too (jane-doe.com), so only its first letter is shown
            out.append(f"{path}: an e-mail address (not shown) at a domain starting with {domain[:1]!r}")
    return sorted(set(out))


def _scan(paths: Iterable[str]) -> _Files:
    return _Files({p: _plain(_read(p)) for p in paths if not p.endswith(_BINARY) and (ROOT / p).is_file()})


@pytest.fixture(scope="module")
def tracked() -> _Files:
    return _scan(_tracked())


def test_the_scan_reads_the_whole_test_tree(tracked):
    """An empty or narrowed file list would pass every rule below (4,500+ files on 2026-12-15)."""
    n, missing = len(tracked), {"tests/fixtures/kenpom/team.json", "tests/README.md"} - set(tracked)
    assert n >= 4000
    assert not missing


def test_a_failing_test_prints_no_content():
    """pytest's long traceback shows the ``tracked`` argument of a failing test."""
    files = _Files({"a.json": "jane@club.example.se"})
    assert repr(files) == saferepr(files) == "<1 files>"


def test_no_fixture_carries_a_cloudflare_obfuscated_email(tracked):
    hits = cfemail_hits(tracked)
    assert not hits, "\n".join([*hits, _HOW_TO_FIX])


def test_no_fixture_carries_the_logged_in_account_bar(tracked):
    hits = account_bar_hits(tracked)
    assert not hits, "\n".join([*hits, _HOW_TO_FIX])


def test_no_fixture_carries_a_personal_email(tracked):
    hits = email_hits(tracked)
    assert not hits, "\n".join([*hits, _HOW_TO_FIX])


def _planted(body: bytes) -> Tuple[List[str], List[str]]:
    files = _Files({"tests/fixtures/x/planted.html": _plain(body)})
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
        b'<a href="cdn-cgi/l/email-protection#%s">x</a>',
        b'el.setAttribute("data-cfemail", "%s")',
        b'{"cfemail": "%s"}',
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
        b"<p>jane.doe&amp;#64;%s</p>",
        b"<p>jane.doe&#38;#64;%s</p>",
        b"<p>jane.doe&#x26;#x40;%s</p>",
        b"<p>jane.doe&amp;amp;commat;%s</p>",
        b"q=jane.doe%%26%%2364%%3B%s",
        b"q=jane.doe%%26commat%%3B%s",
        b"q=jane.doe%%5Cu0040%s",
        b'{"contact": "jane.doe\\u0026#64;%s"}',
        b'{"contact": "jane.doe\\u005cu0040%s"}',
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


@pytest.mark.parametrize(
    "tail",
    [
        "\u00a0070",  # no-break space, then a phone number
        "\u2013 070",  # en dash
        "\u200b070",  # zero-width space
        "\u00e4r",  # a letter
        "\n070",
        "\t070",
    ],
    ids=["nbsp", "en_dash", "zero_width", "letter", "newline", "tab"],
)
def test_what_follows_an_address_does_not_hide_it(tail):
    """Stripping the backslash of an escape glued its code to the address (``.comu00a0070``), which hid it."""
    planted = "jane@example.com" + tail
    codes = "".join(f"\\u{ord(c):04x}" if not (c.isascii() and c.isalnum()) else c for c in tail)
    short = "".join(f"\\x{ord(c):02x}" if ord(c) < 256 and not (c.isascii() and c.isalnum()) else c for c in tail)
    entity = "".join(f"&#{ord(c)};" if not (c.isascii() and c.isalnum()) else c for c in tail)
    bodies = [planted, json.dumps(planted), json.dumps(json.dumps(planted))]
    bodies += ["jane@example.com" + t for t in (codes, short, entity)]
    for body in bodies:
        assert len(_planted(body.encode("utf-8"))[1]) == 1, ascii(body)


def test_unescaping_only_adds_hits():
    """An address the stored text shows counts even where unescaping would join the next word to it."""
    body = b"u=jane@example.com%2Dclub"
    assert not _EMAIL.search(_unescape(body.decode()))
    assert len(_planted(body)[1]) == 1


@pytest.mark.parametrize(
    "address",
    [
        "jane@x.xn--p1ai",
        "jane@x.\u0440\u0444",
        "j\u00f6rg@club.example.se",
        "\u00e5info@brynas.se",
        "jane@m\u00e4lar.se",
    ],
    ids=["punycode_tld", "cyrillic_tld", "letter_in_local", "letter_before_a_role", "letter_in_domain"],
)
def test_a_non_ascii_address_is_caught(address):
    for body in (address.encode("utf-8"), json.dumps(address).encode(), address.encode("ascii", "xmlcharrefreplace")):
        assert len(_planted(body)[1]) == 1
    if address.endswith("info@brynas.se"):
        assert len(_planted(address.encode("latin-1"))[1]) == 1  # a byte that is not UTF-8


@pytest.mark.parametrize("encoding", ["utf-16", "utf-16-be", "utf-16-le"])
def test_a_utf16_file_is_decoded(tmp_path, encoding):
    bom = {"utf-16": b"", "utf-16-be": codecs.BOM_UTF16_BE, "utf-16-le": codecs.BOM_UTF16_LE}[encoding]
    body = bom + "jane@jane-doe.example.se".encode(encoding)
    for name, data in (("x.json", body), ("x.json.gz", gzip.compress(body))):
        (tmp_path / name).write_bytes(data)
        assert len(email_hits(_scan([str(tmp_path / name)]))) == 1


@pytest.mark.parametrize("cut", [slice(None, 30), slice(5, None), slice(None, -9)], ids=["short", "no_magic", "no_crc"])
def test_a_broken_gz_does_not_stop_the_scan(tmp_path, cut):
    (tmp_path / "x.json.gz").write_bytes(gzip.compress(bytes(range(256)) * 20)[cut])
    assert len(_scan([str(tmp_path / "x.json.gz")])) == 1


def test_the_guards_leave_allowed_forms_alone():
    assert _planted(b'{"c": "info@brynas.se", "d": "mailto:info%40brynas.se", "e": "x\\ninfo@brynas.se"}') == ([], [])
    for text in ("\u2013info@brynas.se\u00a0070", "\u200binfo@brynas.se\u2013", "\ninfo@brynas.se\n"):
        assert _planted(text.encode("utf-8")) == _planted(json.dumps(text).encode()) == ([], [])
    assert _planted(b"u=mailto%3Ainfo@brynas.se&v=%0Ainfo%40brynas.se%20x") == ([], [])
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
        (b"Logged in as:", b"Member:"),  # the expiry date alone, below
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
    if new == b"Member:":
        assert hits(planted) == []
        planted = planted.replace(b"Account</a> (REDACTED)", b"Account</a> ( expired 1/2/30 )")
    for body in (planted, json.dumps(planted.decode()).encode()):
        assert hits(body) == ["planted.html: KenPom's logged-in account bar is not redacted"]
