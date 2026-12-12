#!/usr/bin/env python3
"""Calendar-driven weekly crawl scheduler (hands-off).

Calendar
  Week 1 starts on the first Tuesday of the (UTC) year. Weeks 1..CYCLE_WEEKS
  are crawl weeks (Tuesday..Monday). Everything after week CYCLE_WEEKS, up to
  the first Tuesday of the next year, is a rest period (no-op).
  The week number is a pure function of the date: no counter, no drift.

Stages (strictly in order, each its own CI job and its own time budget)
  hot:  crawled every week with --min-priority. Priority is the review rate measured at an
        app's last crawl (reviews per second); NEW_APP_PRIORITY (1.0) is the value the catalog
        gives newly released apps, so those are always hot. The threshold is the priority of the
        HOT_APPS-th highest measured app (0 < priority < 1.0), recomputed from the info DB every
        time the stage starts (a resumed run sees the priorities its first slice updated). Ties
        that would stretch the measured set past HOT_CAP raise the threshold; at the limit only
        the new apps stay hot.
  tail: every released app in this week's slot: appid are spread over 50 weeks via hash function,
        passed to the crawler as --appids. An app that is also hot is crawled twice; the second
        pass only fetches reviews newer than the stored frontier.

Steam maintenance: the pipeline stops itself before the weekly blackout window. A stage is not
started, and no continuation is requested, when fewer than MIN_USEFUL_MINUTES remain before it.

State: scheduler/progress.json, committed to the repo's default branch through the GitHub
  contents API (needs GH_TOKEN, GITHUB_REPOSITORY, DEFAULT_BRANCH and contents: write)
  {"year": 2026, "week": 48, "stages": {"hot": "done"}, "launches": {"hot": 1}}
  A stage is absent (not started / retry fresh), "partial" (budget stop,
  resume from checkpoint) or "done". A new (year, week) resets everything.

Invoked as:  python -m tools.gha_rotation run-stage {hot|tail}
Cron starts the workflow every Tuesday. A stage that stops on its time budget or fails
re-dispatches the workflow (up to MAX_LAUNCHES launches per stage per week); the new run
resumes the pending stage. Runs are idempotent for a given (year, week).
Auth: HF_TOKEN or OIDC for the HF dataset (resolved by huggingface_hub); GH_TOKEN for GitHub.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import subprocess
import sys
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from sqlalchemy import select

from db.info_models import App, InfoDatabase
from pipeline.hf_store import HfStore
from pipeline.queue import _released_eligibility
from pipeline.steam_maintenance import effective_max_minutes

STAGES = ("hot", "tail")
CYCLE_WEEKS = 50
TAIL_HASH_VERSION = 1
TAIL_HASH_DIGEST_SIZE = 8
TAIL_HASH_PERSON = b"AppidsTail"
HOT_APPS = 1000  # measured apps in the weekly hot set
HOT_CAP = 2 * HOT_APPS  # ties may stretch the measured set up to this many apps
NEW_APP_PRIORITY = 1.0  # catalog value for newly released apps; not a measured rate
STAGE_BUDGET_MINUTES = 320  # per stage job; job timeout is 330
MIN_USEFUL_MINUTES = 30  # below this the Steam blackout is too close to start a stage
MAX_LAUNCHES = 6  # per stage per week, including the first
MAX_ARGV_CHARS = 120_000  # a single argv string is capped at ~128 KiB on Linux
REPO_PROGRESS = "scheduler/progress.json"
REPO_INFO_DB = "info/steam_apps_info.db"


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
# selection (pure functions of the info DB, the week and the stored hot threshold)
# ---------------------------------------------------------------------------
def ensure_info_db(repo: str, base_path: Path) -> Path:

    store = HfStore(repo)
    store.pull_info_db(base_path)
    dest = base_path / "db" / "info" / "steam_apps_info.db"
    if not dest.is_file():
        raise RuntimeError(f"info database not found on the Hub dataset {repo}")

    return dest


def list_eligible_apps(info_db_path: Path) -> list[tuple[int, float | None]]:
    """(appid, priority) of every released, crawlable app."""

    with InfoDatabase(info_db_path) as database, database.session() as session:
        rows = session.execute(select(App.appid, App.priority).where(_released_eligibility()).order_by(App.appid)).all()

    return [(int(appid), None if priority is None else float(priority)) for appid, priority in rows]


def hot_threshold(
    apps: list[tuple[int, float | None]], n: int = HOT_APPS, cap: int = HOT_CAP
) -> tuple[float | None, int]:
    """(min priority, apps at or above it) for the weekly hot set, or (None, 0) if there is none.

    New apps (priority >= NEW_APP_PRIORITY) are always hot and do not count towards n or cap.
    """
    new = sum(1 for _, p in apps if p is not None and p >= NEW_APP_PRIORITY)
    only_new = (NEW_APP_PRIORITY, new) if new else (None, 0)
    measured = sorted((p for _, p in apps if p is not None and 0 < p < NEW_APP_PRIORITY), reverse=True)[: cap + 1]
    if not measured:
        return only_new

    threshold = measured[min(n, len(measured)) - 1]
    while sum(p >= threshold for p in measured) > cap:  # ties stretch the set past the cap
        higher = [p for p in measured if p > threshold]
        if not higher:
            return only_new
        threshold = min(higher)

    return threshold, sum(p >= threshold for p in measured) + new


def tail_bucket(appid: int) -> int:
    """Stable assignment of an appid to one of the annual tail buckets."""
    payload = f"{TAIL_HASH_VERSION}:{appid}".encode("ascii")
    digest = hashlib.blake2b(
        payload,
        digest_size=8,
        person=TAIL_HASH_PERSON,
    ).digest()

    value = int.from_bytes(digest, byteorder="big")
    return value % CYCLE_WEEKS


def tail_due(
    apps: list[tuple[int, float | None]],
    week: int,
) -> list[int]:
    """Return apps assigned to this week's tail bucket."""
    if not 1 <= week <= CYCLE_WEEKS:
        raise ValueError(f"Invalid crawl week: {week}")

    return [appid for appid, _ in apps if tail_bucket(appid) == week - 1]


# ---------------------------------------------------------------------------
# stage runner
# ---------------------------------------------------------------------------
def build_args(
    stage: str, *, resume: bool, base_path: Path, repo: str, hot_min: float | None, appids: list[int]
) -> list[str]:
    args = [
        "--base-path", str(base_path),
        "--workspace", "remote",
        "--hf-repo", repo,
        "--max-minutes", str(STAGE_BUDGET_MINUTES),
        "--pics-reserve-minutes", "0",
        "--log-level", "INFO",
    ]  # fmt: skip

    if stage == "hot":
        args += ["--min-priority", repr(hot_min)]
    else:
        csv = ",".join(map(str, appids))
        if len(csv) > MAX_ARGV_CHARS:
            raise SystemExit(f"tail list too long for one argv ({len(csv)} chars); needs a CLI --appids-file")
        args += ["--appids", csv]

    args.append("--continue-from-checkpoint" if resume else "--clear-run")

    return args


def aligned_budget_minutes(now: datetime | None = None) -> int:
    """Minutes a stage will really get: the pipeline caps its budget before the Steam blackout."""
    return int(effective_max_minutes(STAGE_BUDGET_MINUTES, now=now) or 0)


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

    usable = aligned_budget_minutes()
    if usable < MIN_USEFUL_MINUTES:
        _summary(f"{tag}: Steam maintenance is too close ({usable} usable minutes); not starting")

        return 0

    apps = list_eligible_apps(ensure_info_db(repo, base_path))
    appids: list[int] = []

    if stage == "hot":
        hot_min, hot_count = hot_threshold(apps)
        if hot_min is None:
            progress["stages"][stage] = "done"

            save_progress(progress, f"scheduler: {tag} done (no hot set)")
            _summary(f"{tag}: no app qualifies for the hot set")

            return 0

        detail = f"priority >= {hot_min!r}, {hot_count} apps"

    else:
        hot_min = None
        appids = tail_due(apps, week)
        if not appids:
            progress["stages"][stage] = "done"
            save_progress(progress, f"scheduler: {tag} done (no apps due)")

            _summary(f"{tag}: no apps due")

            return 0
        detail = f"{len(appids)} apps due"

    args = build_args(stage, resume=status == "partial", base_path=base_path, repo=repo, hot_min=hot_min, appids=appids)
    launches = progress.setdefault("launches", {})
    launches[stage] = launches.get(stage, 0) + 1

    _summary(f"{tag}: starting ({'resume' if status == 'partial' else 'fresh'}, {detail})")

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

    if launches[stage] >= MAX_LAUNCHES:
        _summary(f"{tag}: {outcome}; giving up for this week after {MAX_LAUNCHES} launches")
    elif aligned_budget_minutes() < MIN_USEFUL_MINUTES:
        _summary(f"{tag}: {outcome}; Steam maintenance is too close, no continuation requested")
    else:
        request_rerun()
        _summary(f"{tag}: {outcome}; continuation requested ({launches[stage]}/{MAX_LAUNCHES})")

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
