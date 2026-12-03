#!/usr/bin/env python3
"""Calendar-driven weekly crawl scheduler (hands-off).

Calendar
  Week 1 starts on the first Tuesday of the (UTC) year. Weeks 1..CYCLE_WEEKS
  are crawl weeks (Tuesday..Monday). Everything after week CYCLE_WEEKS, up to
  the first Tuesday of the next year, is a rest period (no-op).
  The week number is a pure function of the date: no counter, no drift.

Stages (strictly in order, each its own CI job and its own time budget)
  high      priority >= HIGH_MIN                           every crawl week
  low       cohort `week` of LOW_EDGES (inclusive edges)   once per cycle
  coverage  released apps with priority NULL/0 and appid % CYCLE_WEEKS == week-1

State: scheduler/progress.json, committed to the repo's default branch through the GitHub
  contents API (needs GH_TOKEN, GITHUB_REPOSITORY, DEFAULT_BRANCH and contents: write)
  {"year": 2026, "week": 48, "stages": {"high": "done", "low": "partial"}}
  A stage is absent (not started / retry fresh), "partial" (budget stop,
  resume from checkpoint) or "done". A new (year, week) resets everything.

Invoked as:  python -m tools.gha_rotation run-stage {high|low|coverage}
Cron starts the workflow every Tuesday. A stage that stops on its time budget or fails
re-dispatches the workflow (up to MAX_LAUNCHES launches per stage per week); the new run
resumes the pending stage. Runs are idempotent for a given (year, week).
Auth: HF_TOKEN or OIDC for the HF dataset (resolved by huggingface_hub); GH_TOKEN for GitHub.
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import shutil
import subprocess
import sys
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

CYCLE_WEEKS = 50
STAGES = ("high", "low", "coverage")
STAGE_BUDGET_MINUTES = 320  # per stage job; job timeout is 330
MAX_LAUNCHES = 6  # per stage per week, including the first
MAX_ARGV_CHARS = 120_000  # a single argv string is capped at ~128 KiB on Linux
REPO_PROGRESS = "scheduler/progress.json"
REPO_INFO_DB = "info/steam_apps_info.db"

HIGH_MIN = 0.001453846627971936  # inclusive lower bound of the weekly hot queue (= last low edge)

# CYCLE_WEEKS + 1 ascending edges -> CYCLE_WEEKS cohorts; week k = [edges[k-1], edges[k]].
# The last edge equals HIGH_MIN. edges[0] is tiny so every priority > 0 falls in a cohort;
# priority 0 and NULL belong to the coverage stage only.
LOW_EDGES: list[float] = [
    1e-16,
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
    HIGH_MIN,
]


# ---------------------------------------------------------------------------
# calendar
# ---------------------------------------------------------------------------
def first_tuesday(year: int) -> date:
    d = date(year, 1, 1)
    return d + timedelta(days=(1 - d.weekday()) % 7)  # Monday=0, Tuesday=1


def cycle_week(today: date) -> int | None:
    """1..CYCLE_WEEKS during the crawl period, None during the rest period."""
    start = first_tuesday(today.year)
    if today < start:
        return None
    week = (today - start).days // 7 + 1

    return week if week <= CYCLE_WEEKS else None


def cohort_bounds(week: int) -> tuple[float, float]:
    if len(LOW_EDGES) != CYCLE_WEEKS + 1:
        raise ValueError(f"LOW_EDGES needs {CYCLE_WEEKS + 1} values, has {len(LOW_EDGES)}")
    if any(a >= b for a, b in zip(LOW_EDGES, LOW_EDGES[1:])):
        raise ValueError("LOW_EDGES must be strictly increasing")

    return LOW_EDGES[week - 1], LOW_EDGES[week]


# ---------------------------------------------------------------------------
# progress state: a JSON file committed to the repo's default branch
# ---------------------------------------------------------------------------
def _gh_api(endpoint: str, *, method: str = "GET", payload: dict | None = None) -> subprocess.CompletedProcess:
    cmd = ["gh", "api", "-X", method, endpoint]
    if payload is not None:
        cmd += ["--input", "-"]

    return subprocess.run(
        cmd, input=json.dumps(payload) if payload is not None else None, capture_output=True, text=True, check=False
    )


def _contents_endpoint() -> str:
    return f"repos/{os.environ['GITHUB_REPOSITORY']}/contents/{REPO_PROGRESS}"


def _branch() -> str:
    return os.environ.get("DEFAULT_BRANCH") or os.environ["GITHUB_REF_NAME"]


def _read_state_file() -> tuple[dict | None, str | None]:
    """(content, blob sha) of the state file on the default branch, or (None, None) if absent."""
    result = _gh_api(f"{_contents_endpoint()}?ref={_branch()}")
    if result.returncode != 0:
        if "404" in result.stderr or "Not Found" in result.stderr:
            return None, None
        raise RuntimeError(f"reading {REPO_PROGRESS} failed: {result.stderr.strip()}")
    obj = json.loads(result.stdout)

    return json.loads(base64.b64decode(obj["content"]).decode("utf-8")), obj["sha"]


def _write_state_file(progress: dict, message: str) -> None:
    body = json.dumps(progress, indent=2) + "\n"
    for attempt in range(3):
        _, sha = _read_state_file()
        payload = {"message": message, "branch": _branch(), "content": base64.b64encode(body.encode()).decode()}
        if sha:
            payload["sha"] = sha

        result = _gh_api(_contents_endpoint(), method="PUT", payload=payload)
        if result.returncode == 0:
            return

        if attempt == 2 or "409" not in result.stderr:
            raise RuntimeError(f"writing {REPO_PROGRESS} failed: {result.stderr.strip()}")


def load_progress(year: int, week: int) -> dict:
    data, _ = _read_state_file()
    if data is not None and data.get("year") == year and data.get("week") == week:
        data.setdefault("stages", {})
        return data

    return {"year": year, "week": week, "stages": {}}


def save_progress(progress: dict, message: str) -> None:
    _write_state_file({**progress, "updated_at": datetime.now(UTC).isoformat()}, message)


# ---------------------------------------------------------------------------
# coverage selection (stateless: the slot is a pure function of appid and week)
# ---------------------------------------------------------------------------
def ensure_info_db(repo: str, base_path: Path) -> Path:
    from huggingface_hub import hf_hub_download

    dest = base_path / "db" / "info" / "steam_apps_info.db"
    if not dest.is_file():
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(hf_hub_download(repo_id=repo, repo_type="dataset", filename=REPO_INFO_DB), dest)

    return dest


def list_released_zero_null_appids(info_db_path: Path) -> list[int]:
    from sqlalchemy import or_, select

    from db.info_models import App, InfoDatabase
    from pipeline.queue import _released_eligibility

    with InfoDatabase(info_db_path) as database, database.session() as session:
        rows = session.scalars(
            select(App.appid)
            .where(_released_eligibility())
            .where(or_(App.priority.is_(None), App.priority == 0))
            .order_by(App.appid)
        ).all()

    return [int(a) for a in rows]


def coverage_due(candidates: list[int], week: int) -> list[int]:
    return [a for a in candidates if a % CYCLE_WEEKS == week - 1]


# ---------------------------------------------------------------------------
# stage runner
# ---------------------------------------------------------------------------
def build_args(stage: str, week: int, *, resume: bool, base_path: Path, repo: str, appids: list[int]) -> list[str]:
    args = [
        "--base-path", str(base_path),
        "--workspace", "remote",
        "--hf-repo", repo,
        "--max-minutes", str(STAGE_BUDGET_MINUTES),
        "--pics-reserve-minutes", "0",
        "--log-level", "INFO",
    ]  # fmt: skip

    if stage == "high":
        args += ["--min-priority", repr(HIGH_MIN)]
    elif stage == "low":
        lo, hi = cohort_bounds(week)
        args += ["--min-priority", repr(lo), "--max-priority", repr(hi)]
    else:
        csv = ",".join(map(str, appids))
        if len(csv) > MAX_ARGV_CHARS:
            raise SystemExit(f"coverage list too long for one argv ({len(csv)} chars); needs a CLI --appids-file")
        args += ["--include-unprioritized", "--appids", csv]

    if resume:
        args.append("--continue-from-checkpoint")
    elif stage in ("high", "coverage"):  # fresh high and coverage runs start with --clear-run
        args.append("--clear-run")

    return args


def request_rerun() -> None:
    """Dispatch this workflow again (no inputs); the new run continues the pending stage."""
    ref = os.environ.get("GITHUB_WORKFLOW_REF")
    if not ref:
        return

    workflow = Path(ref.split("@")[0]).name
    subprocess.run(
        [
            "gh",
            "workflow",
            "run",
            workflow,
            "--repo",
            os.environ["GITHUB_REPOSITORY"],
            "--ref",
            os.environ["GITHUB_REF_NAME"],
        ],
        check=True,
    )


def _summary(line: str) -> None:
    print(line, flush=True)
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if path:
        with open(path, "a", encoding="utf-8") as fh:
            fh.write(line + "\n")


def run_stage(repo: str, stage: str, *, today: date, base_path: Path) -> int:
    week = cycle_week(today)
    if week is None:
        _summary(f"{today}: rest period, nothing to do")

        return 0

    progress = load_progress(today.year, week)
    status = progress["stages"].get(stage)
    tag = f"{today.year} week {week}/{CYCLE_WEEKS} [{stage}]"

    if status == "done":
        _summary(f"{tag}: already done")
        return 0

    for prev in STAGES[: STAGES.index(stage)]:
        if progress["stages"].get(prev) != "done":
            _summary(f"{tag}: waiting for {prev} (the continuation run picks this up)")
            return 0

    appids: list[int] = []
    if stage == "coverage":
        appids = coverage_due(list_released_zero_null_appids(ensure_info_db(repo, base_path)), week)
        if not appids:
            progress["stages"][stage] = "done"
            save_progress(progress, f"scheduler: {tag} done (no apps due)")
            _summary(f"{tag}: no apps due")

            return 0

    args = build_args(stage, week, resume=status == "partial", base_path=base_path, repo=repo, appids=appids)
    launches = progress.setdefault("launches", {})
    launches[stage] = launches.get(stage, 0) + 1
    _summary(
        f"{tag}: starting ({'resume' if status == 'partial' else 'fresh'}"
        + (f", {len(appids)} apps due)" if stage == "coverage" else ")")
    )
    code = subprocess.run([sys.executable, "-m", "pipeline.cli", *args], check=False).returncode

    if code == 0:
        progress["stages"][stage] = "done"
        save_progress(progress, f"scheduler: {tag} done")
        _summary(f"{tag}: done")

        return 0

    if code == 2:  # time budget reached
        progress["stages"][stage] = "partial"
        outcome = "budget stop"
    else:
        outcome = f"pipeline failed with exit {code}"
    save_progress(progress, f"scheduler: {tag} {outcome}")
    if launches[stage] < MAX_LAUNCHES:
        request_rerun()
        _summary(f"{tag}: {outcome}; continuation requested ({launches[stage]}/{MAX_LAUNCHES})")
    else:
        _summary(f"{tag}: {outcome}; giving up for this week after {MAX_LAUNCHES} launches")

    return 0 if code == 2 else code


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("run-stage")
    p.add_argument("stage", choices=STAGES)
    args = parser.parse_args(argv)

    repo = os.environ["HF_REPO"]
    today = date.fromisoformat(os.environ["CRAWL_DATE"]) if os.environ.get("CRAWL_DATE") else datetime.now(UTC).date()
    base_path = Path(os.environ.get("GITHUB_WORKSPACE", "."))

    return run_stage(repo, args.stage, today=today, base_path=base_path)


if __name__ == "__main__":
    raise SystemExit(main())
