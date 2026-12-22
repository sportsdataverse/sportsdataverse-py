"""The modules the audit found short of napoleon sections stay complete (C-L50, C-L55, C-L60, B-L24)."""

from __future__ import annotations

from pathlib import Path

from tools.check_docstrings import check_file, main

ROOT = Path(__file__).resolve().parents[1]
AUDITED = [
    "sportsdataverse/find.py",
    "sportsdataverse/validation",
    "sportsdataverse/_rds.py",
    "sportsdataverse/dl_utils.py",
    "sportsdataverse/errors.py",
    "sportsdataverse/pwhl/pwhl_api.py",
    "sportsdataverse/nfl/nfl_game_rosters.py",
]


def test_audited_modules_have_every_section(capsys):
    assert main([str(ROOT / p) for p in AUDITED]) == 0, capsys.readouterr().out


def test_every_audited_path_holds_python():
    """R1000-4: a renamed or emptied directory would make the check above pass on nothing."""
    for p in AUDITED:
        path = ROOT / p
        assert path.exists(), p
        assert path.is_file() or any(path.rglob("*.py")), f"{p} holds no .py file"


def test_overload_group_still_requires_documented_implementation(tmp_path):
    path = tmp_path / "overloads.py"
    path.write_text(
        """from typing import overload as _overload
@_overload
def lookup(x: int) -> int: ...
@_overload
def lookup(x: str) -> str: ...
def lookup(x):
    raise ValueError
""",
        encoding="utf-8",
    )
    lines, missing, prompts = check_file(path)
    assert (missing, prompts) == (5, 0)
    assert lines == [f"{path}:6 lookup: missing Args:, Returns:, Raises:, Example:, See Also:"]


def test_orphan_overloads_and_unrelated_decorators_stay_in_audit(tmp_path):
    path = tmp_path / "orphan.py"
    path.write_text(
        """import typing as t
from other import overload
@t.overload
def lost(x): ...
@overload
def custom(x): ...
def custom(x): return x
@t.overload
def concrete(x): return x
def concrete(x): return x
""",
        encoding="utf-8",
    )
    lines, missing, prompts = check_file(path)
    assert (len(lines), missing, prompts) == (5, 20, 0)


def test_checker_wants_a_literal_block_in_example(tmp_path):
    """R1000-1: an ``Example:`` with prose only (no ``::`` literal block) is a gap."""
    f = tmp_path / "m.py"
    f.write_text(
        'def f():\n    """Do it.\n\n    Returns:\n        int.\n\n    Example:\n        Call f() and print it.\n\n'
        '    See Also:\n        * g\n    """\n    return 1\n',
        encoding="utf-8",
    )
    lines, missing, prompts = check_file(f)
    assert (missing, prompts) == (1, 0) and "'::' literal block" in lines[0]


def test_checker_reports_a_missing_example(tmp_path):
    f = tmp_path / "m.py"
    f.write_text(
        'def f(x):\n    """Do it.\n\n    Args:\n        x: x.\n\n    Returns:\n        int.\n\n'
        '    See Also:\n        * g\n    """\n    if x:\n        raise ValueError\n    return 1\n',
        encoding="utf-8",
    )
    lines, missing, prompts = check_file(f)
    assert (missing, prompts) == (2, 0)  # Raises: (the body raises) and Example:
    assert "Raises:" in lines[0] and "Example:" in lines[0]


def test_rebinding_an_overload_alias_restores_the_audit(tmp_path):
    path = tmp_path / "rebound.py"
    path.write_text(
        """from typing import overload
from other import overload
@overload
def custom(x): ...
def custom(x): return x
import typing as t
t = other
@t.overload
def assigned(x): ...
def assigned(x): return x
from typing import overload as stub
def stub(x): return x
@stub
def decorated(x): ...
def decorated(x): return x
import typing_extensions as t
@t.overload
def genuine(x: int) -> int: ...
@t.overload
def genuine(x: str) -> str: ...
def genuine(x): return x
""",
        encoding="utf-8",
    )
    lines, missing, prompts = check_file(path)
    assert (len(lines), missing, prompts) == (8, 32, 0)


def test_module_alias_survives_local_targets_and_bare_annotations(tmp_path):
    path = tmp_path / "scopes.py"
    path.write_text(
        """import typing as t
from typing import overload
values = [t for t in (1, 2)]
overload: t.Any
@t.overload
def lookup(x: int) -> int: ...
@overload
def lookup(x: str) -> str: ...
def lookup(x): raise ValueError
overload: t.Any = other
@overload
def changed(x): ...
def changed(x): return x
""",
        encoding="utf-8",
    )
    lines, missing, prompts = check_file(path)
    assert (len(lines), missing, prompts) == (3, 13, 0)
    assert lines[0].startswith(f"{path}:9 lookup:")
    assert all(" changed:" in line for line in lines[1:])


def test_checker_skips_overload_stubs_but_not_the_function(tmp_path):
    """The documented function sits under its ``@overload`` stubs, which carry no docstring by design."""
    f = tmp_path / "m.py"
    f.write_text(
        "import typing\nfrom typing import overload\n\n"
        "@overload\ndef f(x: int) -> int: ...\n@typing.overload\ndef f(x: str) -> str: ...\n"
        "def f(x):\n    return x\n",
        encoding="utf-8",
    )
    lines, missing, _ = check_file(f)
    assert missing == 4 and len(lines) == 1 and ":8 f:" in lines[0]
