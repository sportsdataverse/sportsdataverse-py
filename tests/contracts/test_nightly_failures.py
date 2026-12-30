"""Keep the two Dec 22 nightly failures identifiable without exposing test data."""

import json

from tools.nightly_failures import failed_nodes


def test_nightly_node_summary(tmp_path):
    cache = tmp_path / "lastfailed"
    assert not failed_nodes(cache)
    hockey = "tests/hockeytech/test_parsers.py::test_every_hockeytech_returns_table_documents_its_ids_as_integer"
    docs = "tests/test_docstring_sections.py::test_audited_modules_have_every_section"
    cache.write_text(json.dumps({hockey: True, docs: True, docs + "[arg]": True, "tests/unsafe|node": True}))
    assert failed_nodes(cache) == f"{hockey}|{docs}"
    cache.write_text(json.dumps({hockey: True, docs: False}))
    assert failed_nodes(cache) == hockey
