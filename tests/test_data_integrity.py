"""end-data integrity: no missing / duplicate / malformed durable reviews"""

from __future__ import annotations

import os
from pathlib import Path

os.environ["OPEN_BATCH_BYTES"] = "50000"

from db.open_batch import (
    appids_pending_local,
    freeze_open_batch,
    list_frozen_batch_paths,
    list_open_batch_paths,
    open_batch_path,
)
from pipeline.batch_store import flush_batch, reconcile_remote_workspace
from tests.helpers import (
    FakeHub,
    as_store,
    complete_app,
    count_reviews,
    empty_checkpoint,
    make_fragment,
    review_ids,
    seed_info,
    workspace,
)


def test_no_duplicate_ids_within_open_batch(tmp: Path) -> None:
    base = workspace(tmp / "dup")

    seed_info(base, [1])
    make_fragment(base, 1, n_reviews=3, recommendation_prefix="x")
    make_fragment(base, 1, n_reviews=3, recommendation_prefix="x")

    path = open_batch_path(base)
    assert path is not None
    ids = review_ids(path)
    assert len(ids) == 3
    assert count_reviews(path) == 3


def test_multi_app_open_batch_counts(tmp: Path) -> None:
    base = workspace(tmp / "multi")

    seed_info(base, [1, 2, 3])
    make_fragment(base, 1, n_reviews=2)
    make_fragment(base, 2, n_reviews=5)
    make_fragment(base, 3, n_reviews=1)
    assert count_reviews(open_batch_path(base)) == 8
    assert appids_pending_local(base) == {1, 2, 3}


def test_publish_all_frozen_after_multiple_failures(tmp: Path) -> None:
    """CRITICAL: multiple leftover *.db must all reach Hub"""
    base = workspace(tmp / "multi_frozen")
    hub = FakeHub(tmp / "hub_mf")

    seed_info(base, [1, 2, 3])
    empty_checkpoint(base, workspace="remote")
    # batch 1: write, freeze, fail publish
    make_fragment(base, 1, n_reviews=4, pad_bytes=60000, recommendation_prefix="a")
    complete_app(base, 1, workspace="remote")
    freeze_open_batch(base)

    hub.fail_next_publish = True

    try:
        flush_batch(base, store=as_store(hub))
    except RuntimeError:
        pass

    assert len(list_frozen_batch_paths(base)) == 1

    # batch 2: new open, write, freeze, fail again
    make_fragment(base, 2, n_reviews=5, pad_bytes=60000, recommendation_prefix="b")
    complete_app(base, 2, workspace="remote")
    freeze_open_batch(base)

    hub.fail_next_publish = True

    try:
        flush_batch(base, store=as_store(hub))
    except RuntimeError:
        pass

    assert len(list_frozen_batch_paths(base)) == 2

    # successful flush must upload BOTH
    make_fragment(base, 3, n_reviews=2, pad_bytes=100, recommendation_prefix="c")
    complete_app(base, 3, workspace="remote")
    assert flush_batch(base, store=as_store(hub))
    assert list_frozen_batch_paths(base) == []
    assert hub.all_hub_review_count() == 4 + 5 + 2
    assert {"a_0", "b_0", "c_0"} <= hub.all_hub_review_ids()


def test_publish_failure_leaves_db_not_tmp(tmp: Path) -> None:
    base = workspace(tmp / "fail")
    hub = FakeHub(tmp / "hub_f")
    hub.fail_next_publish = True

    seed_info(base, [1])
    empty_checkpoint(base, workspace="remote")
    make_fragment(base, 1, n_reviews=3, pad_bytes=60000)
    complete_app(base, 1, workspace="remote")

    try:
        flush_batch(base, store=as_store(hub))
    except RuntimeError:
        pass

    assert list_open_batch_paths(base) == []
    assert len(list_frozen_batch_paths(base)) == 1
    assert hub.hub_merged_files() == []


def test_retry_after_fail_preserves_all_ids(tmp: Path) -> None:
    base = workspace(tmp / "retry")
    hub = FakeHub(tmp / "hub_r")

    seed_info(base, [1])
    empty_checkpoint(base, workspace="remote")
    make_fragment(base, 1, n_reviews=10, pad_bytes=60000, recommendation_prefix="r")
    complete_app(base, 1, workspace="remote")

    hub.fail_next_publish = True

    try:
        flush_batch(base, store=as_store(hub))
    except RuntimeError:
        pass

    ids_local = review_ids(list_frozen_batch_paths(base)[0])

    assert flush_batch(base, store=as_store(hub))
    assert hub.all_hub_review_ids() == ids_local
    assert count_reviews is not None


def test_gha_wipe_only_loses_unpushed(tmp: Path) -> None:
    base = workspace(tmp / "gha1")
    hub = FakeHub(tmp / "hub_gha")

    seed_info(base, [1, 2])
    empty_checkpoint(base, workspace="remote")
    make_fragment(base, 1, n_reviews=7, pad_bytes=60000, recommendation_prefix="p")
    complete_app(base, 1, workspace="remote")
    flush_batch(base, store=as_store(hub))
    make_fragment(base, 2, n_reviews=9, pad_bytes=1000, recommendation_prefix="u")
    complete_app(base, 2, workspace="remote")
    # wipe local
    base2 = workspace(tmp / "gha2")
    reconcile_remote_workspace(as_store(hub), base2, min_priority=0, workspace="remote")

    assert hub.all_hub_review_count() == 7
    assert "u_0" not in hub.all_hub_review_ids()
    assert 2 not in hub.hub_completed()


def test_prefer_local_keeps_unpushed_open_segment(tmp: Path) -> None:
    base = workspace(tmp / "vps")
    hub = FakeHub(tmp / "hub_v")

    seed_info(base, [1, 2, 30, 31])
    empty_checkpoint(base, workspace="remote")
    for a in (1, 2):
        make_fragment(base, a, n_reviews=2, pad_bytes=30000, recommendation_prefix=f"h{a}")
        complete_app(base, a, workspace="remote")

    flush_batch(base, store=as_store(hub))

    for a in (30, 31):
        make_fragment(base, a, n_reviews=3, pad_bytes=1000, recommendation_prefix=f"l{a}")
        complete_app(base, a, workspace="remote")

    prefer = reconcile_remote_workspace(as_store(hub), base, min_priority=0, workspace="remote")

    assert prefer == "local"
    assert {30, 31} <= appids_pending_local(base)
    flush_batch(base, store=as_store(hub))
    assert hub.all_hub_review_count() == 2 + 2 + 3 + 3


def test_local_flush_no_missing_ids(tmp: Path) -> None:
    base = workspace(tmp / "loc")

    seed_info(base, [1, 2])
    empty_checkpoint(base)
    make_fragment(base, 1, n_reviews=4, pad_bytes=30000, recommendation_prefix="x")
    make_fragment(base, 2, n_reviews=6, pad_bytes=30000, recommendation_prefix="y")
    complete_app(base, 1)
    complete_app(base, 2)

    expected = review_ids(open_batch_path(base))

    flush_batch(base, store=None)
    frozen = list_frozen_batch_paths(base)

    assert len(frozen) == 1
    assert review_ids(frozen[0]) == expected
