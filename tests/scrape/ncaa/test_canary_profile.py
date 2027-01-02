"""The vendor transport's browser profiles are removed, not leaked (2026-11-03).

``_PatchrightTransport`` used to ``mkdtemp`` a ``patchright_udd_*`` profile on every launch (one per
proxy rotation) and never delete it: 35,308 of them, about 88 GB, filled the droplet's root disk.
No browser runs here: ``patchright.sync_api`` is replaced by a recording fake.
"""

from __future__ import annotations

import atexit
import os
import struct
import sys
import tempfile
import time
import types
import zlib
from pathlib import Path

import pytest

from sportsdataverse.mbb import _ncaa_browser_profiles as P
from sportsdataverse.mbb import mbb_ncaa_fetch as F
from sportsdataverse.scrape.ncaa import canary


class _Ctx:
    def __init__(self, launches: list, kw: dict) -> None:
        launches.append(kw)
        self.pages = [object()]
        self.closed = False

    def close(self) -> None:
        self.closed = True


class _Pw:
    def __init__(self, launches: list) -> None:
        self.chromium = types.SimpleNamespace(launch_persistent_context=lambda **kw: _Ctx(launches, kw))

    def stop(self) -> None:
        pass


@pytest.fixture
def fake_browser(tmp_path, monkeypatch):
    launches: list = []
    module = types.ModuleType("patchright.sync_api")
    module.sync_playwright = lambda: types.SimpleNamespace(start=lambda: _Pw(launches))
    monkeypatch.setitem(sys.modules, "patchright", types.ModuleType("patchright"))
    monkeypatch.setitem(sys.modules, "patchright.sync_api", module)
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    registered: list = []
    monkeypatch.setattr(atexit, "register", registered.append)  # canary imports atexit inside _ensure
    return launches, registered


def _profiles(root: Path) -> "list[str]":
    return sorted(p.name for p in root.iterdir() if p.is_dir())


def test_each_launch_gets_a_marked_profile_and_a_rotation_removes_the_old_one(tmp_path, fake_browser):
    launches, registered = fake_browser
    t = canary._PatchrightTransport()

    t._ensure({"http": "http://u:p@host:10001"})
    first = Path(launches[0]["user_data_dir"])
    assert first.parent == tmp_path and first.name.startswith(F._PROFILE_PREFIX)
    assert (first / F._OWNER_FILE).read_text() == str(os.getpid())

    t._ensure({"http": "http://u:p@host:10002"})  # proxy rotated: relaunch
    second = Path(launches[1]["user_data_dir"])
    assert not first.exists() and second.exists()
    assert _profiles(tmp_path) == [second.name]

    t.close()
    assert _profiles(tmp_path) == []
    # one close() handler, not one per relaunch (weakref.finalize registers its own once, ignored)
    assert [fn for fn in registered if getattr(fn, "__self__", None) is t] == [t.close]


@pytest.mark.parametrize(
    ("make", "ensure"), [(canary._PatchrightTransport, "_ensure"), (F.playwright_transport, "_ensure_page")]
)
def test_every_launch_asks_for_a_new_exit_ip_when_the_vendor_pins_it_to_a_session_id(fake_browser, make, ensure):
    launches, _ = fake_browser
    t = make()
    sticky = {"http": "http://user-u-country-us-session-x0-sessionduration-30:p@host:7000"}
    for _i in range(2):  # the same pool entry again, as after a denial on a one-proxy pool
        getattr(t, ensure)(sticky)
        t.close()
    getattr(t, ensure)({"http": "http://plain:p@host:10001"})
    t.close()
    users = [kw["proxy"]["username"] for kw in launches]
    assert users[2] == "plain"
    assert all(u.endswith("-sessionduration-30") for u in users[:2])  # the field after the id survives
    ids = [u.removeprefix("user-u-country-us-session-").removesuffix("-sessionduration-30") for u in users[:2]]
    assert len({*ids, "x0"}) == 3 and all(len(i) == 12 for i in ids)


@pytest.mark.parametrize(
    ("make", "ensure"), [(canary._PatchrightTransport, "_ensure"), (F.playwright_transport, "_ensure_page")]
)
def test_every_launch_asks_for_a_new_exit_ip_when_the_session_id_is_in_the_password(fake_browser, make, ensure):
    """Evomi's form."""
    launches, _ = fake_browser
    t = make()
    for _i in range(2):
        getattr(t, ensure)({"http": "http://user:pw_country-US_session-x00000_lifetime-60@host:1000"})
        t.close()
    assert {kw["proxy"]["username"] for kw in launches} == {"user"}
    sticky = [kw["proxy"]["password"] for kw in launches]
    ids = [p.removeprefix("pw_country-US_session-").removesuffix("_lifetime-60") for p in sticky]
    assert len({*ids, "x00000"}) == 3 and all(i.isalnum() and 6 <= len(i) <= 15 for i in ids)  # the ids Evomi accepts


@pytest.mark.parametrize(
    "proxy",
    [
        "http://user:pw_hardsession-x00000@host:1000",  # Evomi's two "never change this IP" forms
        "http://user:pw_lockedsession-x00000@host:1000",
        "http://user:pw-session-x00000@host:1000",  # a password that only looks like Decodo's username form
        "http://user:secret_session-x@host:1000",  # a fixed password: Evomi's ids have 6 to 15 characters
        "http://user:secret_session-x0000000000000000@host:1000",
        "http://a-session-b.example.com:8080",  # the host, and no login
    ],
)
def test_a_proxy_without_a_renewable_session_id_is_left_alone(proxy):
    assert F._fresh_session(proxy) == proxy


@pytest.mark.parametrize("login", ["me@x.com-session-abcdef:p", "user:se@cret_session-abcdef"])
def test_an_at_sign_in_the_login_neither_stops_renewal_nor_shows_in_the_log(login):
    fresh = F._fresh_session(f"http://{login}@host:1000")
    assert "abcdef" not in fresh and fresh.endswith("@host:1000")
    assert F._redact_proxy_url(fresh) == "http://<redacted>:<redacted>@host:1000"


def _entry(key: str, *headers: bytes, body: bytes = b"body") -> bytes:
    """A cache entry as Chromium's simple cache writes it: key, body, headers, each with its end record."""

    def end(data: bytes, flags: int) -> bytes:
        return struct.pack("<QIIII", P._CACHE_END_MAGIC, flags, zlib.crc32(data), len(data), 0)

    lines = b"\0".join([b"HTTP/1.1 200", b"content-length:4", *headers])
    meta = b"\x01\x02" + lines + b"\0\0" + b"peer"
    head = struct.pack("<QIIII", P._CACHE_MAGIC, 5, len(key), 0, 0) + key.encode()
    return head + body + end(body, 1) + meta + b"k" * 32 + end(meta, 3)


_SITE = "1/0/_dk_https://ncaa.org https://ncaa.org https://stats.ncaa.org"


@pytest.mark.parametrize(
    ("make", "ensure"), [(canary._PatchrightTransport, "_ensure"), (F.playwright_transport, "_ensure_page")]
)
def test_a_new_session_gets_the_shared_files_and_nothing_else(fake_browser, monkeypatch, make, ensure):
    monkeypatch.setattr(P, "_shared_files", {})
    launches, _ = fake_browser
    t = make()
    getattr(t, ensure)({"http": "http://u:p@host:10001"})
    cache = Path(launches[0]["user_data_dir"], P._CACHE_SUBDIR)
    assert not cache.exists()  # nothing to seed yet
    cache.mkdir(parents=True)
    entries = {
        "a_0": _entry(f"{_SITE}/assets/application-1f.js"),
        "b_0": _entry(f"{_SITE}/assets/application-7a.css"),
        "c_0": _entry("1/0/_dk_https://ncaa.org https://ncaa.org https://s.go-mpulse.net/boomerang/EVKJV"),
        "d_0": _entry(f"{_SITE}/contests/1/team_stats"),  # its ETag names the session
        "e_0": _entry(f"{_SITE}/stats_terms"),
        "f_0": _entry(f"{_SITE}/assets/logo.png"),
        "g_0": b"cut",
        "h_0": b"\0" * 24 + b"https://stats.ncaa.org/assets/x.js",  # another format
        "i_0": _entry("1/0/_dk_x x https://x.example/?u=https://stats.ncaa.org/assets/x.js"),
        "index": b"idx",
    }
    for age, (name, data) in enumerate(entries.items()):  # i_0 is the newest, so it would win if it matched
        (cache / name).write_bytes(data)
        os.utime(cache / name, (age, age))

    getattr(t, ensure)({"http": "http://u:p@host:10002"})  # rotated: a new profile
    seeded = Path(launches[1]["user_data_dir"], P._CACHE_SUBDIR)
    assert {f.name: f.read_bytes() for f in seeded.iterdir()} == {k: entries[k] for k in ("a_0", "b_0", "c_0", "index")}
    t.close()


def test_a_remembered_file_names_no_session():
    entry = _entry(
        f"{_SITE}/assets/a.js",
        b'Server-Timing:ak_p; desc="1797907298245_399642189"',
        b'ETag:W/"9debaf"',
        b"X-New:session-7",
        b"Cache-Control:max-age=9",
    )
    clean = P._without_session(entry)
    assert clean is not None and len(clean) == len(entry)
    assert not any(secret in clean for secret in (b"39964", b"9debaf", b"session-7"))
    assert all(kept in clean for kept in (b"HTTP/1.1 200\0content-length:4\0", b"\0Cache-Control:max-age=9\0\0peer"))
    assert P._without_session(clean) == clean  # its checksums hold, or Chromium would drop the file


@pytest.mark.parametrize("cut", ["body", "tail", "bit", "header", "magic", "short"])
def test_a_damaged_file_is_not_remembered(cut):
    key = f"{_SITE}/assets/a.js"
    good = _entry(key)
    at = 24 + len(key)
    damaged = {
        "body": good[: at + 2],
        "tail": good[:-10],
        "bit": good[:at] + b"X" + good[at + 1 :],
        "header": good.replace(b"peer", b"pear"),
        "magic": good[:-24] + b"\0" + good[-23:],
        "short": _entry(key, body=b"bo"),  # an aborted download: whole records, less body than the header says
    }
    assert P._without_session(good) is not None
    assert P._without_session(damaged[cut]) is None


def test_a_deploy_replaces_the_old_file(tmp_path, monkeypatch):
    monkeypatch.setattr(P, "_shared_files", {})
    cache = tmp_path / P._CACHE_SUBDIR
    cache.mkdir(parents=True)
    names = ("1_0", "2_0")
    for name in names:
        (cache / name).write_bytes(_entry(f"{_SITE}/assets/{name}.js"))
    P._keep_shared_files(tmp_path)  # no index yet: Chromium was killed
    assert P._shared_files == {}
    (cache / "index").write_bytes(b"idx")
    for new in names:  # the old file was seeded into the same cache; both ways round, as the listing order is arbitrary
        for name in names:
            os.utime(cache / name, (name == new, name == new))
        P._keep_shared_files(tmp_path)
        assert P._shared_files["js"][0] == new


def test_a_full_disk_only_costs_traffic(tmp_path, monkeypatch):
    monkeypatch.setattr(P, "_shared_files", {"js": ("1_0", b"x")})

    def _full(self, *_a, **_k):
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(Path, "write_bytes", _full)
    P._seed_shared_files(tmp_path / "next")


def test_same_proxy_reuses_the_session(tmp_path, fake_browser):
    launches, _ = fake_browser
    t = canary._PatchrightTransport()
    t._ensure({"http": "http://u:p@host:10001"})
    t._ensure({"http": "http://u:p@host:10001"})
    assert len(launches) == 1
    t.close()


def test_sweep_reaps_stale_legacy_patchright_profiles_only(tmp_path):
    old = tmp_path / "patchright_udd_old"
    young = tmp_path / "patchright_udd_young"
    unrelated = tmp_path / "something_else"
    for d in (old, young, unrelated):
        d.mkdir()
    two_days_ago = time.time() - 2 * 86_400
    os.utime(old, (two_days_ago, two_days_ago))
    os.utime(unrelated, (two_days_ago, two_days_ago))

    assert F._sweep_orphan_profiles(str(tmp_path)) == 1
    assert _profiles(tmp_path) == ["patchright_udd_young", "something_else"]


def test_a_failed_launch_removes_its_profile(tmp_path, fake_browser, monkeypatch):
    launches, _ = fake_browser

    def _refuse(self, launches, kw):
        launches.append(kw)
        raise RuntimeError("proxy refused")

    monkeypatch.setattr(_Ctx, "__init__", _refuse)
    t = canary._PatchrightTransport()
    with pytest.raises(RuntimeError, match="proxy refused"):
        t._ensure({"http": "http://u:p@host:10001"})
    assert Path(launches[0]["user_data_dir"]).name.startswith(F._PROFILE_PREFIX)
    assert _profiles(tmp_path) == []
    assert t._pw is None and t._temp_dir is None


def test_a_failed_cleanup_unmarks_the_leftover(tmp_path, fake_browser, monkeypatch):
    launches, _ = fake_browser
    t = canary._PatchrightTransport()
    t._ensure({"http": "http://u:p@host:10001"})
    profile = Path(launches[0]["user_data_dir"])
    (profile / "locked").write_text("x")

    def _busy(self):
        raise PermissionError("in use")

    monkeypatch.setattr(tempfile.TemporaryDirectory, "cleanup", _busy)
    monkeypatch.setattr(canary.shutil, "rmtree", lambda *a, **k: None)  # nothing can be removed
    t.close()
    assert not (profile / F._OWNER_FILE).exists()  # so the sweep ages it out as unmarked


@pytest.mark.parametrize("transport", ["fetch", "canary"])
def test_noise_hosts_leave_the_metered_proxy_only_when_asked(fake_browser, monkeypatch, transport):
    launches, _ = fake_browser

    def launch(proxies: dict) -> dict:
        t = F._PlaywrightTransport() if transport == "fetch" else canary._PatchrightTransport()
        (t._ensure_page if transport == "fetch" else t._ensure)(proxies)
        t.close()
        return launches[-1]

    proxied = {"http": "http://u:p@host:10001"}
    plain = launch(proxied)
    assert "bypass" not in plain["proxy"] and not any("resolver" in a for a in plain.get("args", ()))

    monkeypatch.setenv("SDV_PY_NCAA_BLOCK_NOISE", "1")
    quiet = launch(proxied)
    # off the proxy AND unresolvable: never fetched from this machine's own address instead
    rules = next(a for a in quiet["args"] if a.startswith("--host-resolver-rules="))
    for host in P._NOISE_HOSTS:
        assert {host, f".{host}"} <= set(quiet["proxy"]["bypass"].split(","))
        assert f"MAP {host} ~NOTFOUND" in rules and f"MAP *.{host} ~NOTFOUND" in rules
    assert "ncaa" not in quiet["proxy"]["bypass"]
    assert [a for a in quiet["args"] if a != rules] == list(plain.get("args", ()))
    assert "resolver" not in str(launch({}).get("args"))  # no proxy: nothing to save
