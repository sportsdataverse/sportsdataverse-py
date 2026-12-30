"""Report alert 161 against each locked Pillow resolution. Never change the lock."""

from __future__ import annotations

import json
from pathlib import Path
from typing import TYPE_CHECKING

from packaging.specifiers import SpecifierSet

import sys
from collections.abc import Callable

if sys.version_info >= (3, 11):
    import tomllib
else:
    import tomli as tomllib

if TYPE_CHECKING or __package__:
    from .main_checks import api
else:
    from main_checks import api


def resolution_report(alert: dict, packages: list[dict]) -> dict:
    if alert["dependency"]["package"]["name"].lower() != "pillow":
        raise ValueError("unexpected dependency for alert 161")
    advisory = alert["security_vulnerability"]
    affected = SpecifierSet(advisory["vulnerable_version_range"])
    paths = [
        {
            "version": package["version"],
            "markers": package.get("resolution-markers", []),
            "affected": affected.contains(package["version"], prereleases=True),
        }
        for package in packages
        if package["name"].lower() == "pillow"
    ]
    if not paths:
        raise ValueError("missing Pillow resolution")
    return {
        "state": alert["state"],
        "first_patch": (advisory["first_patched_version"] or {}).get("identifier"),
        "resolutions": paths,
        "alert_fixed_and_lock_clear": alert["state"] == "fixed" and not any(path["affected"] for path in paths),
    }


def wheel_matrix(release: dict) -> dict[str, dict[str, bool]]:
    """Report ordinary CPython wheel availability, independently of the advisory."""
    from packaging.tags import cpython_tags
    from packaging.utils import parse_wheel_filename
    from packaging.version import Version

    info = release["info"]
    if info["name"].lower() != "pillow":
        raise ValueError("unexpected PyPI project")
    version = Version(info["version"])
    files = []
    for item in release["urls"]:
        if item["packagetype"] != "bdist_wheel" or item["yanked"]:
            continue
        name, build, _, tags = parse_wheel_filename(item["filename"])
        if name != "pillow" or build != version:
            raise ValueError("unexpected Pillow wheel")
        requires = SpecifierSet(item["requires_python"] or info["requires_python"] or "")
        files.append((requires, tags))
    platforms = {
        "linux_x86_64": [f"manylinux_2_{n}_x86_64" for n in range(5, 40)]
        + ["manylinux2014_x86_64", "manylinux2010_x86_64", "manylinux1_x86_64"],
        "windows_x86_64": ["win_amd64"],
    }
    result: dict[str, dict[str, bool]] = {}
    for minor in range(10, 16):
        python = f"3.{minor}"
        result[python] = {}
        for platform, targets in platforms.items():
            usable = set(cpython_tags((3, minor), abis=[f"cp3{minor}"], platforms=targets))
            result[python][platform] = any(python in spec and not usable.isdisjoint(tags) for spec, tags in files)
    return result


def missing_wheels(matrix: dict[str, dict[str, bool]]) -> list[str]:
    """List absent support, including lanes missing from the wheel response."""
    return [
        f"3.{minor}/{target}"
        for minor in range(10, 16)
        for target in ("linux_x86_64", "windows_x86_64")
        if not matrix.get(f"3.{minor}", {}).get(target, False)
    ]


def patch_wheels(version: str, *, locked: list[dict] | None = None) -> dict[str, dict[str, bool]]:
    from urllib.request import urlopen

    from packaging.version import Version

    expected = Version(version)
    if expected.is_prerelease or expected.is_devrelease or expected.local is not None:
        raise ValueError("Expected a stable public Pillow patch")
    with urlopen(f"https://pypi.org/pypi/pillow/{expected}/json", timeout=30) as response:
        release = json.load(response)
    if Version(release["info"]["version"]) != expected:
        raise ValueError("unexpected PyPI version")
    if locked is not None:
        release = locked_release(release, locked)
    return wheel_matrix(release)


def locked_release(release: dict, wheels: list[dict]) -> dict:
    """Only a PyPI wheel with the exact locked filename and digest can satisfy a lane."""
    from urllib.parse import unquote, urlsplit

    locked = {(unquote(urlsplit(w["url"]).path.rsplit("/", 1)[-1]), w["hash"]) for w in wheels}
    return dict(
        release,
        urls=[
            item
            for item in release["urls"]
            if item["packagetype"] == "bdist_wheel"
            and (item["filename"], "sha256:" + item["digests"]["sha256"]) in locked
        ],
    )


def locked_wheel_gaps(
    resolutions: list[dict], lookup: Callable[[str], dict[str, dict[str, bool]]] = patch_wheels
) -> dict[str, str]:
    """Match each supported Python and platform to exactly one usable lock lane.

    PyPI's first patched release can drop an older interpreter. Check the
    actual lock too, including backports and platform-dependent resolutions.
    """
    from packaging.markers import Marker

    versions = {row["version"] for row in resolutions}
    matrices = {version: lookup(version) for version in sorted(versions)}
    gaps = {}
    for minor in range(10, 16):
        python = f"3.{minor}"
        for target, platform in (("linux_x86_64", "linux"), ("windows_x86_64", "win32")):
            environment = {
                "python_full_version": python + ".0",
                "python_version": python,
                "sys_platform": platform,
                "platform_machine": "AMD64" if platform == "win32" else "x86_64",
                "platform_system": "Windows" if platform == "win32" else "Linux",
                "os_name": "nt" if platform == "win32" else "posix",
                "implementation_name": "cpython",
                "platform_python_implementation": "CPython",
            }
            matches = [
                row["version"]
                for row in resolutions
                if not row["markers"] or any(Marker(expr).evaluate(environment) for expr in row["markers"])
            ]
            lane = f"{python}/{target}"
            if len(matches) != 1:
                gaps[lane] = "ambiguous resolution" if matches else "missing resolution"
            elif not matrices[matches[0]].get(python, {}).get(target):
                gaps[lane] = f"missing wheel for {matches[0]}"
    return gaps


if __name__ == "__main__":
    with Path(__file__).resolve().parents[1].joinpath("uv.lock").open("rb") as stream:
        lock = tomllib.load(stream)
    report = resolution_report(api("dependabot/alerts/161"), lock["package"])
    files = {p["version"]: p["wheels"] for p in lock["package"] if p["name"] == "pillow"}
    report["locked_wheel_gaps"] = locked_wheel_gaps(
        report["resolutions"], lambda version: patch_wheels(version, locked=files[version])
    )
    if report["first_patch"]:
        report["first_patch_wheels"] = patch_wheels(report["first_patch"])
        report["missing_first_patch_wheels"] = missing_wheels(report["first_patch_wheels"])
    print(json.dumps(report, indent=2))
    raise SystemExit(0 if report["alert_fixed_and_lock_clear"] and not report["locked_wheel_gaps"] else 1)
