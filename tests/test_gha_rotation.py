"""Unit tests for GHA rotation helper (no HF network)."""

from __future__ import annotations

import sys
from datetime import timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from tools.gha_rotation import (
    CYCLE_WEEKS,
    build_args,
    cycle_week,
    first_tuesday,
    hot_threshold,
    tail_due,
)


def test_cycle_starts_on_first_tuesday_of_year():
    start = first_tuesday(2026)
    assert start.isoformat() == "2026-01-06"
    assert cycle_week(start) == 1


def test_cycle_week_advances_on_tuesday():
    start = first_tuesday(2026)
    assert cycle_week(start + timedelta(days=6)) == 1
    assert cycle_week(start + timedelta(days=7)) == 2


def test_cycle_ends_after_configured_number_of_weeks():
    start = first_tuesday(2026)
    assert cycle_week(start + timedelta(days=(CYCLE_WEEKS - 1) * 7)) == CYCLE_WEEKS
    assert cycle_week(start + timedelta(days=CYCLE_WEEKS * 7)) is None


def test_hot_threshold_includes_new_apps_and_top_measured_apps():
    apps = [(1, 0.9), (2, 0.8), (3, 0.8), (4, 0.5), (5, 1.0), (6, None)]
    assert hot_threshold(apps, n=2, cap=3) == (0.8, 4)


def test_tail_due_selects_apps_for_week_slot():
    apps = [(49, None), (50, 0.5), (51, 0.8), (19, None), (32, None)]
    assert tail_due(apps, week=3) == [19, 32]


def test_workflow_allows_scheduler_continuations():
    text = (ROOT / ".github/workflows/steam-reviews.yml").read_text()
    assert "timeout-minutes: 330" in text
    assert 'cron: "0 4 * * 3"' in text
    assert "workflow_dispatch" in text
    scheduler = (ROOT / "tools/gha_rotation.py").read_text()
    assert "actions: write" in text
    assert '"workflow",\n            "run",' in scheduler


def test_build_args_select_stage_and_resume_mode(tmp_path: Path):
    base = tmp_path / "workspace"
    hot_args = build_args(
        "hot",
        resume=True,
        base_path=base,
        repo="owner/dataset",
        hot_min=0.75,
        appids=[],
    )
    assert "--min-priority" in hot_args
    assert hot_args[hot_args.index("--min-priority") + 1] == "0.75"
    assert hot_args[-1] == "--continue-from-checkpoint"

    tail_args = build_args(
        "tail",
        resume=False,
        base_path=base,
        repo="owner/dataset",
        hot_min=None,
        appids=[51, 101],
    )
    assert tail_args[tail_args.index("--appids") + 1] == "51,101"
    assert tail_args[-1] == "--clear-run"


def test_clear_run_semantics_documented_in_loop():
    loop = (ROOT / "pipeline/loop.py").read_text()
    assert "if clear_run:" in loop
    assert 'checkpoint["completed_appids"] = []' in loop
    # frontiers are separate path
    assert "clear_recent_entries" in loop
