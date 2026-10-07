"""Command-line entry for the reviews pipeline."""

from __future__ import annotations

import argparse
import asyncio
import logging
from pathlib import Path

from pipeline import BASE_PATH
from pipeline.loop import iterate_over_apps, run_with_maintenance_pauses
from pipeline.queue import MinPriority, parse_min_priority
from pipeline.steam_maintenance import MaintenanceWindow, default_window
from runlog.config import finalize_logging, setup_logging


def _parse_cli_min_priority(value: str) -> MinPriority:
    """Argparse type: validate and normalize min_priority."""
    parse_min_priority(value)  # raises ValueError on bad input
    if value in {"all", "unprioritized"} or value.endswith("+unprioritized"):
        return value
    return float(value)


def _parse_appid_list(value: str) -> list[int]:
    """Comma-separated AppIDs, e.g. '730,570,440'."""
    parts = [p.strip() for p in value.split(",") if p.strip()]
    if not parts:
        raise argparse.ArgumentTypeError("appid list must not be empty")
    try:
        return [int(p) for p in parts]
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"invalid appid list {value!r}: expected comma-separated integers") from exc


def _maintenance_window_from_args(args: argparse.Namespace) -> MaintenanceWindow:
    base = default_window()
    return MaintenanceWindow(
        weekday=base.weekday if args.steam_maintenance_weekday is None else args.steam_maintenance_weekday,
        start_hour=base.start_hour if args.steam_maintenance_start_hour is None else args.steam_maintenance_start_hour,
        start_minute=base.start_minute,
        duration_hours=(
            base.duration_hours
            if args.steam_maintenance_duration_hours is None
            else args.steam_maintenance_duration_hours
        ),
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Crawl Steam reviews into local (or remote) DB fragments.",
    )
    parser.add_argument(
        "--base-path",
        type=Path,
        default=BASE_PATH,
        help="Project base path containing the db/ and checkpoints/ directories.",
    )
    parser.add_argument(
        "--workspace",
        choices=("local", "remote"),
        default="local",
        help="Storage mode (default: local).",
    )
    parser.add_argument(
        "--min-priority",
        type=_parse_cli_min_priority,
        default=0.0,
        help=("Queue filter: number threshold, 'all', 'unprioritized', or '<number>+unprioritized' (default: 0)."),
    )
    parser.add_argument(
        "--until-timestamp",
        type=int,
        default=None,
        help="Global unix-timestamp cutoff applied to every app in this run.",
    )
    parser.add_argument(
        "--continue-from-checkpoint",
        dest="continue_from_checkpoint",
        action="store_true",
        help="Skip appids already listed in checkpoint.completed_appids.",
    )
    parser.add_argument(
        "--clear-run",
        action="store_true",
        help="Reset completed_appids before building the queue.",
    )
    parser.add_argument(
        "--appids",
        type=_parse_appid_list,
        default=None,
        help="Fixed AppID list (comma-separated). Overrides min-priority filter.",
    )
    parser.add_argument(
        "--max-minutes",
        type=int,
        dest="max_minutes",
        default=350,
        help="Optional wall-clock limit: stop starting new apps after this many minutes (default: 350). Safe-exit freeze/publish still runs after the loop.",
    )
    parser.add_argument(
        "--hf-repo",
        type=str,
        default=None,
        help=(
            "HF dataset repo for --workspace remote (e.g. user/steam-reviews-live). Auth via OIDC or HF_TOKEN env only."
        ),
    )
    parser.add_argument(
        "--clear-recent-entries",
        default=False,
        action="store_true",
        help=(
            "WARNING: deletes recent_entries frontiers before the run. "
            "Without --until-timestamp this forces a full reviews fetch from the "
            "API head for affected apps (still limited by filter=recent). "
            "With --appids, only those apps are cleared; otherwise all apps."
        ),
    )
    parser.add_argument(
        "--align-to-steam-maintenance",
        dest="align_to_steam_maintenance",
        action=argparse.BooleanOptionalAction,
        default=True,
        help=(
            "Cap --max-minutes so the run ends before the weekly Steam blackout "
            "(default Tue 20:00–Wed 02:00 UTC). Disable with --no-align-to-steam-maintenance."
        ),
    )
    parser.add_argument(
        "--steam-maintenance-margin-minutes",
        type=float,
        default=30.0,
        help="Minutes to leave before blackout start when aligning (default: 30).",
    )
    parser.add_argument(
        "--pics-reserve-minutes",
        type=float,
        default=0.0,
        help=(
            "Minutes already used (or reserved) for PICS before this crawl; "
            "subtracted from the aligned budget (default: 0)."
        ),
    )
    parser.add_argument(
        "--auto-continue-after-maintenance",
        dest="auto_continue_after_maintenance",
        action=argparse.BooleanOptionalAction,
        default=False,
        help=(
            "After a maintenance-aligned budget stop, sleep until blackout end "
            "+ margin and continue from checkpoint in the same process. "
            "Off by default (GHA should exit). Use on long-lived VPS runs."
        ),
    )
    parser.add_argument(
        "--steam-maintenance-weekday",
        type=int,
        default=None,
        help="Blackout weekday 0=Mon .. 6=Sun (default: 1=Tuesday).",
    )
    parser.add_argument(
        "--steam-maintenance-start-hour",
        type=int,
        default=None,
        help="Blackout start hour UTC (default: 20).",
    )
    parser.add_argument(
        "--steam-maintenance-duration-hours",
        type=float,
        default=None,
        help="Blackout length hours, minimum 6 (default: 6).",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
        help="logging level for stderr (default: INFO).",
    )

    args = parser.parse_args(argv)
    setup_logging(args.log_level, base_path=args.base_path)

    status = "error"
    clean = False
    try:
        run_kwargs = {
            "base_path": args.base_path,
            "min_priority": args.min_priority,
            "until_timestamp_global": args.until_timestamp,
            "workspace": args.workspace,
            "continue_from_checkpoint": args.continue_from_checkpoint,
            "clear_run": args.clear_run,
            "clear_recent_entries": args.clear_recent_entries,
            "set_appid_list": args.appids,
            "max_minutes": args.max_minutes,
            "hf_repo": args.hf_repo,
            "align_to_steam_maintenance": args.align_to_steam_maintenance,
            "steam_maintenance_window": _maintenance_window_from_args(args),
            "steam_maint_margin_minutes": args.steam_maintenance_margin_minutes,
            "pics_reserve_minutes": args.pics_reserve_minutes,
        }
        if args.auto_continue_after_maintenance:
            status = asyncio.run(
                run_with_maintenance_pauses(
                    **run_kwargs,
                    auto_continue_after_maintenance=True,
                )
            )
        else:
            status = asyncio.run(iterate_over_apps(**run_kwargs))
        # clean = queue fully drained with no budget stop or hard error
        clean = status == "drained"
    except (KeyboardInterrupt, SystemExit):
        logging.getLogger(__name__).warning("pipeline interrupted")
        clean = False
        raise
    except (OSError, RuntimeError, ValueError, TypeError) as exc:
        logging.getLogger(__name__).error("%s", exc)
        clean = False
        return 1
    finally:
        finalize_logging(clean=clean)

    if status == "runtime_budget_exceeded":
        return 2

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
