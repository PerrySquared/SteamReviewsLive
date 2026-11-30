#!/usr/bin/env python3
"""Durable GHA scheduler rotation + priority brackets (HF dataset state).

Hub path: scheduler/rotation_state.json

Positions (52-week year):
  1..51  high-priority + one low-priority cohort
  52     unprioritized-only

Priority brackets live in this module (PRIORITY_BRACKETS). Fill high bounds and
low_priority_edges (52 ascending floats → 51 cohorts) before production.

Auth: HF_TOKEN or GHA OIDC (HF_OIDC_RESOURCE). Does not change the crawler CLI.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from datetime import UTC, datetime
from pathlib import Path

from huggingface_hub import HfApi, hf_hub_download
from huggingface_hub.errors import EntryNotFoundError, RepositoryNotFoundError

REPO_PATH = "scheduler/rotation_state.json"
MAX_POSITION = 52  # 51 low cohorts + 1 unprioritized

# ---------------------------------------------------------------------------
# Priority brackets — edit here (or overwrite via generate-and-commit)
# ---------------------------------------------------------------------------
PRIORITY_BRACKETS: dict = {
    "version": 1,
    "generated_from": "TO_BE_FILLED_FROM_PRIORITY_DATASET_SNAPSHOT",
    "priority_direction": "higher_numeric_value_is_more_important",
    # PriorityCalculator: total_reviews / (newest_ts - oldest_ts). Larger => higher.
    "high_priority": {
        # Inclusive; omit max (null) => CLI defaults max to 1. Typical hot set << 100.
        "min_priority": None,
        "max_priority": None,
    },
    # 52 strictly increasing edges -> 51 cohorts.
    # Position/week k: min=edges[k-1], max=edges[k] (inclusive).
    # Queue size = apps in interval that week (no expected_apps).
    "low_priority_edges": None,
}

DEFAULT_STATE = {
    "schema_version": 1,
    "config_version": 1,
    "position": 1,
    "updated_at": None,
    "last_success_position": None,
    "last_status": None,
    "last_band": None,
}


def get_brackets() -> dict:
    return PRIORITY_BRACKETS


def _api():

    return HfApi(token=None)


def load_state(repo_id: str) -> dict:

    try:
        path = hf_hub_download(
            repo_id=repo_id,
            repo_type="dataset",
            filename=REPO_PATH,
        )
    except EntryNotFoundError:
        return dict(DEFAULT_STATE)
    except RepositoryNotFoundError:
        print(f"error: dataset repo not found: {repo_id}", file=sys.stderr)
        raise

    data = json.loads(Path(path).read_text(encoding="utf-8"))
    out = dict(DEFAULT_STATE)
    out.update(data)

    pos = int(out.get("position") or 1)
    if pos < 1 or pos > MAX_POSITION:
        raise ValueError(f"invalid rotation position {pos} (want 1..{MAX_POSITION})")

    out["position"] = pos

    return out


def save_state(repo_id: str, state: dict, *, commit_message: str) -> None:
    payload = dict(DEFAULT_STATE)
    payload.update(state)
    payload["updated_at"] = datetime.now(UTC).isoformat()

    pos = int(payload["position"])
    if pos < 1 or pos > MAX_POSITION:
        raise ValueError(f"invalid rotation position {pos}")

    text = json.dumps(payload, indent=2) + "\n"
    with tempfile.NamedTemporaryFile("w", encoding="utf-8", suffix=".json", delete=False) as tmp:
        tmp.write(text)
        tmp_path = tmp.name

    try:
        _api().upload_file(
            path_or_fileobj=tmp_path,
            path_in_repo=REPO_PATH,
            repo_id=repo_id,
            repo_type="dataset",
            commit_message=commit_message,
        )

    finally:
        Path(tmp_path).unlink(missing_ok=True)


def advance_after_success(state: dict) -> dict:
    pos = int(state["position"])
    state = dict(state)
    state["last_success_position"] = pos
    if pos >= MAX_POSITION:
        state["position"] = 1
    else:
        state["position"] = pos + 1
    state["last_status"] = "success"

    return state


def cohort_bounds_from_edges(edges: list | None, week: int) -> tuple[float, float]:
    """week 1..51 → inclusive [edges[week-1], edges[week]]."""
    if edges is None:
        raise ValueError("low_priority_edges is null — fill PRIORITY_BRACKETS in tools/gha_rotation.py")
    if len(edges) != 52:
        raise ValueError(f"low_priority_edges must have 52 values (51 cohorts), got {len(edges)}")
    if not 1 <= week <= 51:
        raise ValueError(f"low cohort week must be 1..51, got {week}")

    lo = float(edges[week - 1])
    hi = float(edges[week])
    if lo > hi:
        raise ValueError(f"edges not ascending at week {week}: {lo} > {hi}")

    return lo, hi


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", required=True, help="HF dataset id user/name")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_show = sub.add_parser("show", help="print rotation state as JSON")
    p_show.add_argument("--github-output", action="store_true")

    p_brackets = sub.add_parser("brackets", help="print PRIORITY_BRACKETS as JSON")

    p_mark = sub.add_parser("mark-incomplete")
    p_mark.add_argument("--status", required=True)
    p_mark.add_argument("--band", default=None)

    p_adv = sub.add_parser("advance")
    p_adv.add_argument("--band", default=None)
    p_adv.add_argument("--config-version", type=int, default=None)

    p_set = sub.add_parser("set-position")
    p_set.add_argument("--position", type=int, required=True)
    p_set.add_argument("--status", default="manual")

    args = parser.parse_args(argv)
    repo = args.repo

    if args.cmd == "brackets":
        print(json.dumps(get_brackets(), indent=2))
        return 0

    if args.cmd == "show":
        state = load_state(repo)
        print(json.dumps(state, indent=2))
        if args.github_output:
            out = os.environ.get("GITHUB_OUTPUT")
            if not out:
                print("error: GITHUB_OUTPUT not set", file=sys.stderr)
                return 1
            with open(out, "a", encoding="utf-8") as fh:
                fh.write(f"position={state['position']}\n")
                fh.write(f"config_version={state.get('config_version') or 1}\n")
                fh.write(f"last_status={state.get('last_status') or ''}\n")

        return 0

    if args.cmd == "mark-incomplete":
        state = load_state(repo)
        state["last_status"] = args.status
        if args.band:
            state["last_band"] = args.band
        save_state(
            repo,
            state,
            commit_message=f"scheduler: mark incomplete ({args.status}) at position {state['position']}",
        )

        print(json.dumps(state, indent=2))

        return 0

    if args.cmd == "advance":
        state = load_state(repo)
        if args.config_version is not None:
            state["config_version"] = args.config_version
        if args.band:
            state["last_band"] = args.band

        state = advance_after_success(state)
        save_state(
            repo,
            state,
            commit_message=f"scheduler: advance after success → position {state['position']}",
        )

        print(json.dumps(state, indent=2))

        return 0

    if args.cmd == "set-position":
        pos = int(args.position)
        if pos < 1 or pos > MAX_POSITION:
            print(f"error: position must be 1..{MAX_POSITION}", file=sys.stderr)
            return 1

        state = load_state(repo)
        state["position"] = pos
        state["last_status"] = args.status
        save_state(
            repo,
            state,
            commit_message=f"scheduler: manual set-position → {pos}",
        )

        print(json.dumps(state, indent=2))

        return 0

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
