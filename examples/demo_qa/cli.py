from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from dotenv import dotenv_values

ROOT = Path(__file__).resolve().parents[2]
SRC = ROOT / "src"


def ensure_repo_imports() -> None:
    """Ensure local src/ is on sys.path for demo entrypoints."""
    if str(SRC) not in sys.path:
        sys.path.insert(0, str(SRC))


ensure_repo_imports()

from fetchgraph.parsing.repair_runtime import ENV_CAPTURE, ENV_DUMP_DIR  # noqa: E402

from .batch import (  # noqa: E402
    handle_batch,
    handle_case_open,
    handle_case_run,
    handle_chat,
    handle_compare,
    handle_stats,
)  # noqa: E402
from .commands.history import handle_history_case  # noqa: E402
from .commands.report import handle_report_run, handle_report_tag  # noqa: E402
from .commands.tags import handle_tags_list  # noqa: E402
from .data_gen import generate_and_save  # noqa: E402


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Demo QA harness for fetchgraph")
    sub = parser.add_subparsers(dest="command", required=True)

    gen_p = sub.add_parser("gen", help="Generate synthetic dataset")
    gen_p.add_argument("--out", type=Path, required=True)
    gen_p.add_argument("--rows", type=int, default=1000)
    gen_p.add_argument("--seed", type=int, default=None)
    gen_p.add_argument("--enable-semantic", action="store_true")

    chat_p = sub.add_parser("chat", help="Start chat REPL")
    chat_p.add_argument("--data", type=Path, required=True)
    chat_p.add_argument("--schema", type=Path, required=True)
    chat_p.add_argument("--config", type=Path, default=None, help="Path to demo_qa.toml")
    chat_p.add_argument("--enable-semantic", action="store_true")
    chat_p.add_argument("--log-level", default="INFO", help="Logging level (INFO, DEBUG, etc.)")
    chat_p.add_argument("--log-dir", type=Path, default=None, help="Directory for log files")
    chat_p.add_argument("--log-stderr", action="store_true", help="Also stream logs to stderr")
    chat_p.add_argument("--log-jsonl", action="store_true", help="Write logs as JSONL")
    chat_p.add_argument("--verbose", action="store_true", help="Show diagnostic details in chat output")

    batch_p = sub.add_parser("batch", help="Run a batch of questions from a JSONL file")
    batch_p.add_argument("--data", type=Path, required=True)
    batch_p.add_argument("--schema", type=Path, required=True)
    batch_p.add_argument("--config", type=Path, default=None, help="Path to demo_qa.toml")
    batch_p.add_argument("--cases", type=Path, required=True, help="Path to cases jsonl")
    batch_p.add_argument("--tag", type=str, default=None, help="Label this run and use tag-specific latest pointers")
    batch_p.add_argument("--note", type=str, default=None, help="Free-form note to attach to the run metadata")
    batch_p.add_argument(
        "--only-missed",
        action="store_true",
        help="Run only cases missing in effective results for --tag (or latest results when no tag is set)",
    )
    batch_p.add_argument(
        "--only-missed-from",
        type=Path,
        default=None,
        help="Run only cases missing in the provided results.jsonl (or latest if omitted)",
    )
    batch_p.add_argument(
        "--only-missed-effective",
        action="store_true",
        help="Run only cases missing from the effective snapshot for --tag",
    )
    batch_p.add_argument("--out", type=Path, required=False, default=None, help="Path to results jsonl")
    batch_p.add_argument("--artifacts-dir", type=Path, default=None, help="Where to store per-case artifacts")
    batch_p.add_argument("--enable-semantic", action="store_true")
    batch_p.add_argument("--log-level", default="INFO", help="Logging level (INFO, DEBUG, etc.)")
    batch_p.add_argument("--log-dir", type=Path, default=None, help="Directory for log files")
    batch_p.add_argument("--log-stderr", action="store_true", help="Also stream logs to stderr")
    batch_p.add_argument("--log-jsonl", action="store_true", help="Write logs as JSONL")
    batch_p.add_argument("--max-fails", type=int, default=None, help="Maximum allowed failures before stopping")
    batch_p.add_argument("--fail-fast", action="store_true", help="Stop on first failing case")
    batch_p.add_argument(
        "--fail-on",
        choices=["error", "bad", "unchecked", "any", "skipped"],
        default="bad",
        help="Which statuses should cause a failing exit code",
    )
    batch_p.add_argument("--require-assert", action="store_true", help="Treat unchecked cases as failures")
    batch_p.add_argument("--compare-to", type=Path, default=None, help="Path to previous results.jsonl for diff")
    batch_p.add_argument(
        "--only-failed-from",
        type=Path,
        default=None,
        help="Run only cases that failed/mismatched/errored in a previous results.jsonl",
    )
    batch_p.add_argument("--only-failed", action="store_true", help="Use latest run for --only-failed-from automatically")
    batch_p.add_argument(
        "--only-failed-effective",
        action="store_true",
        help="Run only failed/error/mismatch cases from the effective snapshot for --tag",
    )
    batch_p.add_argument(
        "--no-overlay",
        action="store_true",
        help="Ignore latest partial run when selecting only-failed/only-missed (use baseline only)",
    )
    batch_p.add_argument(
        "--anti-flake-passes",
        type=int,
        default=2,
        help="Require N consecutive PASS results to consider a test healed (applies to --only-failed overlay logic)",
    )
    batch_p.add_argument(
        "--strict-scope-history",
        action="store_true",
        help="Require scope_hash match in history when counting consecutive passes (disable migration fallback)",
    )
    batch_p.add_argument(
        "--explain-selection",
        action="store_true",
        help="Explain why cases were selected/healed when using --only-failed/--only-missed",
    )
    batch_p.add_argument(
        "--explain-limit",
        type=int,
        default=20,
        help="Maximum number of cases to include in explain output",
    )
    batch_p.add_argument("--plan-only", action="store_true", help="Run planner only (no fetch/synthesize)")
    batch_p.add_argument("--quiet", action="store_true", help="Print only summary and exit code")
    batch_p.add_argument("--show-failures", type=int, default=10, help="How many failing cases to show")
    batch_p.add_argument("--show-artifacts", action="store_true", help="Show artifact paths for failures")
    batch_p.add_argument("--history", type=Path, default=None, help="Path to history.jsonl (default: <artifacts-dir>/history.jsonl)")
    batch_p.add_argument("--include-tags", type=str, default=None, help="Comma-separated tags to include")
    batch_p.add_argument("--exclude-tags", type=str, default=None, help="Comma-separated tags to exclude")
    batch_p.add_argument("--include-ids", type=Path, default=None, help="Path to file with ids to include (one per line)")
    batch_p.add_argument("--exclude-ids", type=Path, default=None, help="Path to file with ids to exclude (one per line)")
    batch_p.add_argument("--events", choices=["on", "off"], default="on", help="Enable events.jsonl emission")
    batch_p.add_argument("--events-file", type=Path, default=None, help="Override events file path")
    batch_p.add_argument(
        "--fingerprint-verbose",
        action="store_true",
        help="Include per-file entries in data fingerprint (defaults to counts only)",
    )

    case_root = sub.add_parser("case", help="Single-case utilities")
    case_sub = case_root.add_subparsers(dest="case_command", required=True)

    case_run = case_sub.add_parser("run", help="Run a single case by id")
    case_run.add_argument("case_id")
    case_run.add_argument("--cases", type=Path, required=True, help="Path to cases jsonl")
    case_run.add_argument("--data", type=Path, required=True)
    case_run.add_argument("--schema", type=Path, required=True)
    case_run.add_argument("--config", type=Path, default=None)
    case_run.add_argument("--enable-semantic", action="store_true")
    case_run.add_argument("--artifacts-dir", type=Path, default=None)
    case_run.add_argument("--plan-only", action="store_true")

    case_open = case_sub.add_parser("open", help="Show artifacts for a case in a run folder")
    case_open.add_argument("case_id")
    case_open.add_argument("--data", type=Path, required=True)
    case_open.add_argument("--run", type=Path, default=None, help="Run folder (defaults to latest)")
    case_open.add_argument(
        "--artifacts-dir", type=Path, default=None, help="Base artifacts dir for latest lookup (default data/.runs)"
    )

    stats_p = sub.add_parser("stats", help="Show batch history stats")
    stats_p.add_argument("--data", type=Path, default=None, help="Data dir to resolve default history path")
    stats_p.add_argument("--history", type=Path, default=None, help="Path to history.jsonl (default: <data>/.runs/history.jsonl)")
    stats_p.add_argument("--last", type=int, default=10, help="How many recent runs to show")
    stats_p.add_argument("--group-by", choices=["config_hash"], default=None, help="Group stats by config hash")
    stats_p.add_argument("--color", choices=["auto", "always", "never"], default="auto", help="ANSI color mode for stats table")
    stats_p.add_argument(
        "--format",
        choices=["table", "json"],
        default="table",
        help="Output format for stats (JSON is a list; config_hash included when grouped)",
    )

    tags_p = sub.add_parser("tags", help="Tag utilities")
    tags_sub = tags_p.add_subparsers(dest="tags_command", required=True)
    tags_list = tags_sub.add_parser("list", help="List known tags")
    tags_list.add_argument("--data", type=Path, required=True, help="Data dir containing .runs")
    tags_list.add_argument("--pattern", type=str, default=None, help="Glob or re:<regex> to filter tag names")
    tags_list.add_argument("--limit", type=int, default=None, help="Maximum number of tags to display")
    tags_list.add_argument("--sort", choices=["name", "updated"], default="updated", help="Sort order")
    tags_list.add_argument("--format", choices=["table", "json"], default="table", help="Output format")
    tags_list.add_argument("--color", choices=["auto", "always", "never"], default="auto", help="ANSI color mode for table output")

    compare_p = sub.add_parser("compare", help="Compare two batch runs/results by ref")
    compare_p.add_argument("--data", type=Path, default=None, help="Data dir containing .runs (required for run_id/tag/latest refs)")
    base_group = compare_p.add_mutually_exclusive_group(required=True)
    base_group.add_argument(
        "--base",
        type=str,
        help="Baseline ref: /path/results.jsonl | /path/run_dir | <run_id> | latest | tag:<tag> | latest:<tag>",
    )
    base_group.add_argument("--base-tag", type=str, help="[deprecated] Equivalent to --base tag:<tag>")
    new_group = compare_p.add_mutually_exclusive_group(required=True)
    new_group.add_argument(
        "--new",
        type=str,
        help="New ref: /path/results.jsonl | /path/run_dir | <run_id> | latest | tag:<tag> | latest:<tag>",
    )
    new_group.add_argument("--new-tag", type=str, help="[deprecated] Equivalent to --new tag:<tag>")
    compare_p.add_argument("--out", type=Path, default=None, help="Path to markdown report to write")
    compare_p.add_argument("--junit", type=Path, default=None, help="Path to junit xml output")
    compare_p.add_argument("--format", choices=["md", "table", "json"], default="md", help="Output format")
    compare_p.add_argument("--color", choices=["auto", "always", "never"], default="auto", help="ANSI color mode for table output")
    compare_p.add_argument(
        "--fail-on",
        choices=["error", "bad", "unchecked", "any", "skipped"],
        default="bad",
        help="Which statuses should be treated as failures when diffing",
    )
    compare_p.add_argument("--require-assert", action="store_true", help="Treat unchecked cases as failures when diffing")

    history_p = sub.add_parser("history", help="History utilities")
    history_sub = history_p.add_subparsers(dest="history_command", required=True)
    case_hist = history_sub.add_parser("case", help="Show history for a case id")
    case_hist.add_argument("case_id")
    case_hist.add_argument("--data", type=Path, required=True, help="Data dir containing .runs")
    case_hist.add_argument("--artifacts-dir", type=Path, default=None, help="Base artifacts dir (default: <data>/.runs)")
    case_hist.add_argument("--tag", type=str, default=None, help="Filter by tag")
    case_hist.add_argument("--limit", type=int, default=20, help="Limit rows")

    report_p = sub.add_parser("report", help="Reports over runs/effective snapshots")
    report_sub = report_p.add_subparsers(dest="report_command", required=True)
    tag_report = report_sub.add_parser("tag", help="Report current effective snapshot for a tag")
    tag_report.add_argument("--data", type=Path, required=True, help="Data dir containing .runs")
    tag_report.add_argument("--tag", type=str, required=True, help="Tag to report")
    tag_report.add_argument("--verbose", action="store_true", help="Print full counts and summary_by_tag")
    tag_report.add_argument("--changes", type=int, default=1, help="How many effective changes to show (default: 1)")
    tag_report.add_argument("--format", choices=["plain", "table"], default="table", help="Output format")
    tag_report.add_argument("--color", choices=["auto", "always", "never"], default="auto", help="ANSI color mode")
    run_report = report_sub.add_parser("run", help="Report a specific run folder or run_id")
    run_report.add_argument("--data", type=Path, required=True, help="Data dir containing .runs")
    run_report.add_argument("--run", type=Path, required=True, help="Run dir or run_id under runs/")

    return parser


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()

    if args.command in {"chat", "batch"} or (
        args.command == "case" and args.case_command == "run"
    ):
        local_settings = dotenv_values(ROOT / ".env.demo_qa")
        for name in (ENV_CAPTURE, ENV_DUMP_DIR):
            value = local_settings.get(name)
            if value is not None:
                os.environ.setdefault(name, value)

    if args.command == "gen":
        generate_and_save(args.out, rows=args.rows, seed=args.seed, enable_semantic=args.enable_semantic)
        print(f"Generated data in {args.out}")
        raise SystemExit(0)

    if args.command == "chat":
        code = handle_chat(args)
    elif args.command == "batch":
        code = handle_batch(args)
    elif args.command == "case":
        if args.case_command == "run":
            code = handle_case_run(args)
        elif args.case_command == "open":
            code = handle_case_open(args)
        else:
            code = 1
    elif args.command == "stats":
        code = handle_stats(args)
    elif args.command == "compare":
        code = handle_compare(args)
    elif args.command == "history":
        if args.history_command == "case":
            code = handle_history_case(args)
        else:
            code = 1
    elif args.command == "tags":
        if args.tags_command == "list":
            code = handle_tags_list(args)
        else:
            code = 1
    elif args.command == "report":
        if args.report_command == "tag":
            code = handle_report_tag(args)
        elif args.report_command == "run":
            code = handle_report_run(args)
        else:
            code = 1
    else:
        code = 0
    raise SystemExit(code)


if __name__ == "__main__":
    main()
