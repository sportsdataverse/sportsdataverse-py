"""Report alert 161 against each locked Pillow resolution. Never change the lock."""

from __future__ import annotations

import json
from pathlib import Path

from packaging.specifiers import SpecifierSet

try:
    import tomllib
except ImportError:
    import tomli as tomllib

if __package__:
    from .main_checks import api
else:
    from main_checks import api


def resolution_report(alert, packages):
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


def wheel_matrix(release):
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
    result = {}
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


def patch_wheels(version):
    from urllib.request import urlopen

    from packaging.version import Version

    expected = Version(version)
    if expected.is_prerelease or expected.is_devrelease or expected.local is not None:
        raise ValueError("Expected a stable public Pillow patch")
    with urlopen(f"https://pypi.org/pypi/pillow/{expected}/json", timeout=30) as response:
        release = json.load(response)
    if Version(release["info"]["version"]) != expected:
        raise ValueError("unexpected PyPI version")
    return wheel_matrix(release)


if __name__ == "__main__":
    with Path(__file__).resolve().parents[1].joinpath("uv.lock").open("rb") as stream:
        lock = tomllib.load(stream)
    report = resolution_report(api("dependabot/alerts/161"), lock["package"])
    if report["first_patch"]:
        report["first_patch_wheels"] = patch_wheels(report["first_patch"])
        report["missing_first_patch_wheels"] = missing_wheels(report["first_patch_wheels"])
    print(json.dumps(report, indent=2))
    raise SystemExit(0 if report["alert_fixed_and_lock_clear"] else 1)
