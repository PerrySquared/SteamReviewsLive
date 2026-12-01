#!/usr/bin/env python3
"""GHA three-queue weekly scheduler + durable state on the HF dataset.

Hub paths:
  scheduler/rotation_state.json   — week index + status
  scheduler/coverage_success.json — appid -> last successful coverage ISO timestamp

Weekly crawl (sequential, shared budget):
  1. High:   priority >= high_min   (every week)
  2. Low:    one fixed cohort from low_priority_edges (priority > 0, < high_min)
  3. Coverage: released apps with priority IS NULL or == 0, slot for this week

Cycle length: CYCLE_WEEKS (default 50) — intentionally under 52 to absorb
schedule drift so a calendar year can still finish all slots.

PICS is NOT run here; use the separate biweekly Saturday workflow.

Auth: HF_TOKEN or GHA OIDC (HF_OIDC_RESOURCE). Does not change the crawler CLI.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from datetime import UTC, datetime, timedelta
from pathlib import Path

from huggingface_hub import HfApi, hf_hub_download
from huggingface_hub.errors import EntryNotFoundError, RepositoryNotFoundError
from sqlalchemy import or_, select

from db.info_models import App, InfoDatabase
from pipeline.queue import _released_eligibility

REPO_STATE = "scheduler/rotation_state.json"
REPO_COVERAGE = "scheduler/coverage_success.json"

# 50 slots/year: leaves slack vs 52 Wednesdays so drift does not drop a cohort.
CYCLE_WEEKS = 50

# ---------------------------------------------------------------------------
# brackets for cycling
# ---------------------------------------------------------------------------
PRIORITY_BRACKETS: dict = {
    "version": 2,
    "priority_direction": "higher_numeric_value_is_more_important",
    "cycle_weeks": CYCLE_WEEKS,
    # inclusive lower bound for the weekly hot queue. Null until filled.
    "high_priority": {
        "min_priority": 0.001454367804416774,  # e.g. 0.01 → --min-priority 0.01 every week
        "max_priority": None,  # usually None (CLI max defaults to 1)
    },
    # CYCLE_WEEKS + 1 strictly increasing edges -> CYCLE_WEEKS low cohorts.
    # week k: min=edges[k-1], max=edges[k], both inclusive.
    # must cover priority > 0 and priority < high_min (do not include 0 or nulls).
    # example length for CYCLE_WEEKS=50: 51 floats.
    "low_priority_edges": [
        1.0e-16,
        2.227996723205008e-08,
        3.1265902149980735e-08,
        3.966676618627874e-08,
        4.8121363270379545e-08,
        5.7143960356276814e-08,
        6.605403490853791e-08,
        7.524269524777793e-08,
        8.472880221825907e-08,
        9.477249071277288e-08,
        1.0552355005720014e-07,
        1.1668757749375675e-07,
        1.2905828129535314e-07,
        1.4145426107544018e-07,
        1.5518379516858327e-07,
        1.7034834755479422e-07,
        1.8635337792629482e-07,
        2.036302672795668e-07,
        2.2289730925267562e-07,
        2.433654211184674e-07,
        2.65730729311123e-07,
        2.9054204797633874e-07,
        3.1754368789021204e-07,
        3.487203010693778e-07,
        3.825494606047611e-07,
        4.2069732361087855e-07,
        4.643619023209173e-07,
        5.133151723962886e-07,
        5.691743805444844e-07,
        6.325351118818117e-07,
        7.020499098849955e-07,
        7.826523236984679e-07,
        8.805354224322858e-07,
        9.929318062880342e-07,
        1.1222693071208906e-06,
        1.277406280689728e-06,
        1.4582231533406801e-06,
        1.6823150479407815e-06,
        1.947381118795683e-06,
        2.277925891440789e-06,
        2.7068293538761626e-06,
        3.261773435583023e-06,
        3.990165726937538e-06,
        4.970208764732217e-06,
        6.331842127571613e-06,
        8.340579437577517e-06,
        1.1572619036671048e-05,
        1.716187127321643e-05,
        2.9211489164141768e-05,
        6.818040796623939e-05,
        0.001453846627971936,
    ],
}

DEFAULT_STATE = {
    "schema_version": 2,
    "config_version": 2,
    "week_index": 1,  # 1..CYCLE_WEEKS
    "updated_at": None,
    "last_success_week": None,
    "last_status": None,
    "last_band": None,
}


def get_brackets() -> dict:
    return PRIORITY_BRACKETS


def cycle_weeks() -> int:
    return int(PRIORITY_BRACKETS.get("cycle_weeks") or CYCLE_WEEKS)


def _api():
    return HfApi(token=None)


def _download(repo_id: str, path: str) -> Path | None:
    try:
        return Path(hf_hub_download(repo_id=repo_id, repo_type="dataset", filename=path))
    except EntryNotFoundError:
        return None
    except RepositoryNotFoundError:
        print(f"error: dataset repo not found: {repo_id}", file=sys.stderr)
        raise


def _upload(repo_id: str, path_in_repo: str, text: str, commit_message: str) -> None:
    with tempfile.NamedTemporaryFile("w", encoding="utf-8", suffix=".json", delete=False) as tmp:
        tmp.write(text)
        tmp_path = tmp.name

    try:
        _api().upload_file(
            path_or_fileobj=tmp_path,
            path_in_repo=path_in_repo,
            repo_id=repo_id,
            repo_type="dataset",
            commit_message=commit_message,
        )

    finally:
        Path(tmp_path).unlink(missing_ok=True)


def load_state(repo_id: str) -> dict:
    path = _download(repo_id, REPO_STATE)
    out = dict(DEFAULT_STATE)
    if path is not None:
        out.update(json.loads(path.read_text(encoding="utf-8")))
    # migrate old "position" key if present
    if "week_index" not in out and "position" in out:
        out["week_index"] = int(out["position"])

    w = int(out.get("week_index") or 1)
    cw = cycle_weeks()
    if w < 1 or w > cw:
        raise ValueError(f"invalid week_index {w} (want 1..{cw})")

    out["week_index"] = w

    return out


def save_state(repo_id: str, state: dict, *, commit_message: str) -> None:
    payload = dict(DEFAULT_STATE)
    payload.update(state)
    payload["updated_at"] = datetime.now(UTC).isoformat()

    w = int(payload["week_index"])
    cw = cycle_weeks()
    if w < 1 or w > cw:
        raise ValueError(f"invalid week_index {w}")

    _upload(repo_id, REPO_STATE, json.dumps(payload, indent=2) + "\n", commit_message)


def advance_after_success(state: dict) -> dict:
    """Advance week after high + low + coverage all completed successfully."""
    cw = cycle_weeks()
    w = int(state["week_index"])

    state = dict(state)
    state["last_success_week"] = w
    state["week_index"] = 1 if w >= cw else w + 1
    state["last_status"] = "success"

    return state


def cohort_bounds_from_edges(edges: list | None, week: int) -> tuple[float, float]:
    """week 1..CYCLE_WEEKS → inclusive [edges[week-1], edges[week]]."""
    cw = cycle_weeks()
    if edges is None:
        raise ValueError("low_priority_edges is null — fill PRIORITY_BRACKETS in tools/gha_rotation.py")
    if len(edges) != cw + 1:
        raise ValueError(f"low_priority_edges must have {cw + 1} values ({cw} cohorts), got {len(edges)}")
    if not 1 <= week <= cw:
        raise ValueError(f"low cohort week must be 1..{cw}, got {week}")

    lo = float(edges[week - 1])
    hi = float(edges[week])
    if lo > hi:
        raise ValueError(f"edges not ascending at week {week}: {lo} > {hi}")

    return lo, hi


def load_coverage_success(repo_id: str) -> dict[str, str]:
    """Map appid str -> last success ISO timestamp."""
    path = _download(repo_id, REPO_COVERAGE)
    if path is None:
        return {}

    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        return {}

    return {str(k): str(v) for k, v in data.items()}


def save_coverage_success(repo_id: str, mapping: dict[str, str], *, commit_message: str) -> None:
    _upload(repo_id, REPO_COVERAGE, json.dumps(mapping, indent=2, sort_keys=True) + "\n", commit_message)


def coverage_slot(appid: int, weeks: int | None = None) -> int:
    """Stable 0..weeks-1 slot from appid (even split of the initial population)."""
    w = weeks or cycle_weeks()
    return int(appid) % w


def coverage_rest_days() -> int:
    """After a successful coverage crawl, app rests this many days (~full cycle)."""
    return cycle_weeks() * 7


def select_coverage_appids(
    candidate_appids: list[int],
    *,
    week_index: int,
    success_map: dict[str, str],
    now: datetime | None = None,
) -> list[int]:
    """Apps due this week for the zero/NULL coverage queue.

    - Must be in this week's stable slot (appid % CYCLE_WEEKS == week_index-1)
    - And either never succeeded, or last success older than rest window
    """
    now = now or datetime.now(UTC)
    rest = timedelta(days=coverage_rest_days())
    slot = (week_index - 1) % cycle_weeks()
    due: list[int] = []

    for appid in candidate_appids:
        if coverage_slot(appid) != slot:
            continue

        key = str(int(appid))
        prev = success_map.get(key)
        if prev is None:
            due.append(int(appid))
            continue

        try:
            ts = datetime.fromisoformat(prev.replace("Z", "+00:00"))
        except ValueError:
            due.append(int(appid))
            continue

        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=UTC)
        if now - ts >= rest:
            due.append(int(appid))

    return sorted(due)


def mark_coverage_success(
    success_map: dict[str, str],
    appids: list[int],
    *,
    when: datetime | None = None,
) -> dict[str, str]:
    when = when or datetime.now(UTC)
    iso = when.isoformat()
    out = dict(success_map)

    for a in appids:
        out[str(int(a))] = iso

    return out


def list_released_zero_null_appids(info_db_path: str | Path) -> list[int]:
    """Released (or unknown-not-coming-soon) apps with priority IS NULL or == 0."""

    path = Path(info_db_path)
    with InfoDatabase(path) as database, database.session() as session:
        rows = session.scalars(
            select(App.appid)
            .where(_released_eligibility())
            .where(or_(App.priority.is_(None), App.priority == 0))
            .order_by(App.appid)
        ).all()

    return [int(a) for a in rows]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", required=True, help="HF dataset id user/name")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_show = sub.add_parser("show", help="print rotation state as JSON")
    p_show.add_argument("--github-output", action="store_true")

    sub.add_parser("brackets", help="print PRIORITY_BRACKETS as JSON")

    p_mark = sub.add_parser("mark-incomplete")
    p_mark.add_argument("--status", required=True)
    p_mark.add_argument("--band", default=None)

    p_adv = sub.add_parser("advance", help="advance week after full high+low+coverage success")
    p_adv.add_argument("--band", default=None)
    p_adv.add_argument("--config-version", type=int, default=None)

    p_set = sub.add_parser("set-week")
    p_set.add_argument("--week", type=int, required=True)
    p_set.add_argument("--status", default="manual")

    p_cov = sub.add_parser(
        "coverage-appids",
        help="print comma-separated coverage appids for current (or given) week",
    )
    p_cov.add_argument("--info-db", required=True, help="path to steam_apps_info.db")
    p_cov.add_argument("--week", type=int, default=None)
    p_cov.add_argument("--github-output", action="store_true")

    p_cov_mark = sub.add_parser(
        "coverage-mark-success",
        help="record successful coverage for given appids (comma-separated)",
    )
    p_cov_mark.add_argument("--appids", required=True)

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
                fh.write(f"week_index={state['week_index']}\n")
                fh.write(f"cycle_weeks={cycle_weeks()}\n")
                fh.write(f"config_version={state.get('config_version') or 2}\n")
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
            commit_message=f"scheduler: mark incomplete ({args.status}) at week {state['week_index']}",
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
            commit_message=f"scheduler: advance after success → week {state['week_index']}",
        )

        print(json.dumps(state, indent=2))

        return 0

    if args.cmd == "set-week":
        cw = cycle_weeks()
        w = int(args.week)
        if w < 1 or w > cw:
            print(f"error: week must be 1..{cw}", file=sys.stderr)
            return 1

        state = load_state(repo)
        state["week_index"] = w
        state["last_status"] = args.status
        save_state(repo, state, commit_message=f"scheduler: manual set-week → {w}")

        print(json.dumps(state, indent=2))

        return 0

    if args.cmd == "coverage-appids":
        state = load_state(repo)
        week = int(args.week) if args.week is not None else int(state["week_index"])
        success_map = load_coverage_success(repo)
        candidates = list_released_zero_null_appids(args.info_db)
        due = select_coverage_appids(candidates, week_index=week, success_map=success_map)

        joined = ",".join(str(a) for a in due)
        print(joined)
        print(
            f"# coverage week={week} candidates={len(candidates)} due={len(due)}",
            file=sys.stderr,
        )

        if args.github_output:
            out = os.environ.get("GITHUB_OUTPUT")
            if not out:
                print("error: GITHUB_OUTPUT not set", file=sys.stderr)

                return 1
            with open(out, "a", encoding="utf-8") as fh:
                fh.write(f"coverage_count={len(due)}\n")
                # multiline safe
                fh.write(f"coverage_appids={joined}\n")

        return 0

    if args.cmd == "coverage-mark-success":
        raw = [x.strip() for x in args.appids.split(",") if x.strip()]
        appids = [int(x) for x in raw]

        success_map = load_coverage_success(repo)
        success_map = mark_coverage_success(success_map, appids)
        save_coverage_success(
            repo,
            success_map,
            commit_message=f"scheduler: coverage success for {len(appids)} apps",
        )
        print(json.dumps({"marked": len(appids)}, indent=2))

        return 0

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
