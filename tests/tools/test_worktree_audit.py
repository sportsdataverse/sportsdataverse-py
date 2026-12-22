from tools.worktree_audit import blockers


def test_checkout_review_blocks_reuse_cherry_pick_dirty_and_stacked_work():
    pr = {"headRefOid": "abc", "isCrossRepository": False, "state": "MERGED"}
    assert blockers(pr, "abc", "abc", True, [], False, False) == []
    for local, remote, ancestor, open_prs, dirty, ignored in [
        ("new", "abc", True, [], False, False),
        ("abc", "new", True, [], False, False),
        ("abc", "abc", False, [], False, False),
        ("abc", "abc", True, [2], False, False),
        ("abc", "abc", True, [], True, False),
        ("abc", "abc", True, [], False, True),
    ]:
        assert blockers(pr, local, remote, ancestor, open_prs, dirty, ignored)


def test_origin_is_explicit(monkeypatch):
    from tools import worktree_audit

    for url in ["git@github.com:fork/name.git", "https://github.com/fork/name"]:
        monkeypatch.setattr(worktree_audit, "output", lambda *_args, value=url: value)
        assert worktree_audit.origin_repo() == "fork/name"
