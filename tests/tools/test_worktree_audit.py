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
