"""flush, freeze, reconcile, budget"""

from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

os.environ["OPEN_BATCH_BYTES"] = "50000"

from db.open_batch import list_frozen_batch_paths, list_open_batch_paths
from pipeline.batch_store import (
    drop_local_merges_already_on_hub,
    flush_batch,
    pending_exceeds_batch_limit,
    reconcile_remote_workspace,
)
from tests.helpers import (
    FakeHub,
    as_store,
    complete_app,
    empty_checkpoint,
    make_fragment,
    seed_info,
    workspace,
)


def test_size_limit_triggers(tmp: Path) -> None:
    base = workspace(tmp / "sz")

    seed_info(base, [1])
    make_fragment(base, 1, pad_bytes=60000)

    assert pending_exceeds_batch_limit(base)


def test_remote_success_clears_local_frozen(tmp: Path) -> None:
    base = workspace(tmp / "rem")
    hub = FakeHub(tmp / "hub")

    seed_info(base, [1])
    empty_checkpoint(base, workspace="remote")
    make_fragment(base, 1, pad_bytes=60000)
    complete_app(base, 1, workspace="remote")
    flush_batch(base, store=as_store(hub))

    assert list_frozen_batch_paths(base) == []
    assert list_open_batch_paths(base) == []
    assert len(hub.hub_merged_files()) == 1


def test_drop_local_already_on_hub(tmp: Path) -> None:
    base = workspace(tmp / "drop")
    hub = FakeHub(tmp / "hub_d")

    seed_info(base, [1])
    empty_checkpoint(base, workspace="remote")
    make_fragment(base, 1, pad_bytes=60000)
    complete_app(base, 1, workspace="remote")
    flush_batch(base, store=as_store(hub))
    # reintroduce local copy of same name
    hub_file = hub.hub_merged_files()[0]
    local = base / "db/merged" / hub_file.name
    local.parent.mkdir(parents=True, exist_ok=True)
    local.write_bytes(hub_file.read_bytes())
    n = drop_local_merges_already_on_hub(as_store(hub), base)

    assert n == 1
    assert not local.exists()


def test_budget_helpers() -> None:

    from pipeline.loop import RunBudgetExceeded, handle_runtime_limits

    start = datetime.now(UTC) - timedelta(minutes=50)
    handle_runtime_limits(start, None, 1)  # no limit

    try:
        handle_runtime_limits(start, 40, 1)
        raise AssertionError("expected RunBudgetExceeded")
    except RunBudgetExceeded:
        pass

    handle_runtime_limits(start, 60, 1)  # still under 60


def test_inconsistent_prefers_hub(tmp: Path) -> None:
    base = workspace(tmp / "inc")
    hub = FakeHub(tmp / "hub_i")

    seed_info(base, [1])
    empty_checkpoint(base, workspace="remote")
    make_fragment(base, 1, pad_bytes=60000)
    complete_app(base, 1, workspace="remote")
    flush_batch(base, store=as_store(hub))

    from pipeline.checkpoint import _persist_checkpoint

    data = {
        "base_path": str(base),
        "min_priority": "0",
        "until_timestamp": None,
        "workspace": "remote",
        "last_completed_appid": 999,
        "completed_appids": sorted(hub.hub_completed() | {999}),
        "updated_at": datetime.now(UTC).isoformat(),
    }

    _persist_checkpoint(data, base)
    prefer = reconcile_remote_workspace(as_store(hub), base, min_priority=0, workspace="remote")

    assert prefer == "hub"
