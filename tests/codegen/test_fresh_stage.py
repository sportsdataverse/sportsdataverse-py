"""Exercise the generator's real subprocess boundary with two checked-in wrapper modules."""

from __future__ import annotations

import importlib.util
import os
import py_compile
import sys
from pathlib import Path

from tools.codegen import generate


def _render_probe(root: Path) -> None:
    import sportsdataverse as sdv

    # A disposable submodule keeps the check independent of installed copies
    # and never rewrites the checkout. Both renderers inspect the same import.
    sdv.__path__.insert(0, str(root))
    parsed = generate.render_parsed_module("stage_probe")
    views = [generate._doc_view(fn) for _, fn in generate._league_public_callables("stage_probe")]
    (root / "parsed.py").write_text(parsed, encoding="utf-8")
    (root / "references.txt").write_text("\n".join(view["short"] for view in views), encoding="utf-8")


def test_both_renderers_see_a_same_second_wrapper_replacement(tmp_path, monkeypatch):
    from sportsdataverse.cfb.on3 import on3_nil_100

    old, current = ((generate.LIVE / "cfb" / name).read_bytes() for name in ("sports247.py", "on3.py"))
    path = tmp_path / "stage_probe.py"
    size = max(len(old), len(current))
    path.write_bytes(old.ljust(size))
    stamp = path.stat().st_mtime_ns
    py_compile.compile(str(path), doraise=True, invalidation_mode=py_compile.PycInvalidationMode.TIMESTAMP)
    path.write_bytes(current.ljust(size))
    os.utime(path, ns=(stamp, stamp))

    # Positive control. A normal import still runs the old code.
    spec = importlib.util.spec_from_file_location("stage_probe", path)
    stale = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(stale)
    assert "sports247_teams" in stale.__all__

    monkeypatch.setenv("PYTHONPATH", str(generate.ROOT))
    monkeypatch.setattr(generate, "__file__", __file__)

    def render():
        outputs = (tmp_path / "parsed.py", tmp_path / "references.txt")
        for output in outputs:
            output.unlink(missing_ok=True)
        generate._fresh_stage(str(tmp_path))
        return tuple(output.read_bytes() for output in outputs)

    first = render()
    assert b"on3_nil_100" in first[0] and b"sports247_teams" not in first[0]
    summary = generate._doc_view(on3_nil_100)["short"]
    assert summary and summary.encode() in first[1]
    assert render() == first


if __name__ == "__main__":
    _render_probe(Path(sys.argv[1]))
