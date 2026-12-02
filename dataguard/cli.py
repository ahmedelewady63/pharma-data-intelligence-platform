"""Command line for DataGuard. Run from the repository root.

    python -m dataguard.cli profile FILE --source stg_nadac [--key ndc,effective_date]
    python -m dataguard.cli validate FILE.csv|FILE.parquet --source stg_nadac
                            [--format parquet|jsonl] [--threshold RULE_ID=NUMBER] [--out DIR]
                            [--engine python|duckdb] [--reference NAME=FILE]
    python -m dataguard.cli post-match [--match-drug FILE] [--dim-drug FILE] [--run-id ID]
    python -m dataguard.cli report [--run-id ID ...] [--name NAME] [--out DIR]
    python -m dataguard.cli observe [--drug F --reac F --outc F --separator SEP ...]

Outputs go to DATA_DIR/processed/dataguard/ (DATA_DIR from .env, default ./data) unless
--out is given. Values read from a CSV are text; rules convert numbers themselves.
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
from collections.abc import Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from dataguard.engine import RuleDataGuard, new_run_id
from dataguard.outputs import write_outputs


def read_csv(path: str | Path) -> list[dict[str, Any]]:
    with Path(path).open(newline="", encoding="utf-8-sig") as handle:
        return [dict(row) for row in csv.DictReader(handle)]


def parse_thresholds(items: Sequence[str] | None) -> dict[str, int]:
    out: dict[str, int] = {}
    for item in items or []:
        rule_id, sep, number = item.partition("=")
        if not sep or not rule_id.strip():
            raise ValueError(f"bad --threshold {item!r}; use RULE_ID=NUMBER")
        try:
            out[rule_id.strip()] = int(number)
        except ValueError:
            raise ValueError(
                f"bad --threshold {item!r}; the value must be a whole number"
            ) from None
    return out


def _out_dir(args: argparse.Namespace) -> Path:
    if args.out:
        return Path(args.out)
    from dataguard.parquet_out import default_out_dir

    return default_out_dir()


def _profile(args: argparse.Namespace) -> int:
    from dataguard.duckdb_profile import profile_file, profile_rows
    from dataguard.parquet_out import write_table

    keys = [k.strip() for k in args.key.split(",") if k.strip()] if args.key else None
    report = profile_file(args.file, keys)
    run_id = args.run_id or new_run_id()
    path = write_table(
        "profiling_reports",
        profile_rows(report, args.source, run_id),
        _out_dir(args),
        run_id,
        args.source,
    )
    print(
        f"rows: {report['rows']}   duplicates on {report['duplicates']['key']}: "
        f"{report['duplicates']['extra_rows']}"
    )
    for name, info in report["columns"].items():
        print(f"  {name}: missing {info['missing_pct']}%  distinct {info['distinct']}")
    print(f"profile written to {path}")
    if args.json:
        print(json.dumps(report, indent=2, ensure_ascii=False))
    return 0


def parse_references(items: Sequence[str] | None) -> dict[str, str]:
    out: dict[str, str] = {}
    for item in items or []:
        name, sep, path = item.partition("=")
        if not sep or not name.strip() or not path.strip():
            raise ValueError(
                f"bad --reference {item!r}; use NAME=FILE, e.g. stg_faers_demo.primaryid=demo.parquet"  # noqa: E501
            )
        out[name.strip()] = path.strip()
    return out


def parse_reference_exclusions(items: Sequence[str] | None) -> dict[str, str]:
    out: dict[str, str] = {}
    for item in items or []:
        name, sep, path = item.partition("=")
        if not sep or not name.strip() or not path.strip():
            raise ValueError(
                f"bad --reference-excluded {item!r}; use NAME=REJECTED_ROWS_PARQUET"
            )
        out[name.strip()] = path.strip()
    return out


def _validate_duckdb(args: argparse.Namespace) -> int:
    from dataguard.duckdb_validate import validate_file

    if args.format != "parquet":
        raise ValueError("the duckdb engine writes Parquet outputs only (use --format parquet)")
    out = _out_dir(args)
    report = validate_file(
        args.file,
        args.source,
        rules_dir=args.rules_dir,
        thresholds=parse_thresholds(args.threshold),
        enable_proposed=True if args.include_proposed else (args.enable_rule or False),
        drugname_policy=args.drugname_policy,
        references=parse_references(args.reference),
        reference_exclusions=parse_reference_exclusions(args.reference_excluded),
        run_id=args.run_id,
        out_dir=out,
    )
    counts = report.status_counts
    print(f"source: {args.source}   rows: {report.rows}   run: {report.run_id}   engine: duckdb")
    print(
        f"ACCEPTED: {counts['ACCEPTED']}   NEEDS_REVIEW: {counts['NEEDS_REVIEW']}"
        f"   REJECTED: {counts['REJECTED']}   quality score: {report.score}"
    )
    for rule_id, reason in report.skipped_reasons.items():
        print(f"skipped {rule_id}: {reason}")
    if report.proposed_off:
        print(
            f"proposed rules not enabled ({len(report.proposed_off)}): "
            + ", ".join(report.proposed_off)
        )
    print(f"outputs (parquet) in {out.resolve()}")
    for name, path in report.paths.items():
        print(f"  {name}: {path}")
    return 0


def _post_match(args: argparse.Namespace) -> int:
    from dataguard.engine import new_run_id as _new
    from dataguard.post_match_file import write_post_match

    run_id = args.run_id or _new()
    rows, path = write_post_match(run_id, _out_dir(args), args.match_drug, args.dim_drug)
    for row in rows:
        print(
            f"{row['metric']}: {row['numerator']}/{row['denominator']} = {row['value']}  {row['note']}"  # noqa: E501
        )
    if not args.dim_drug:
        print("dim_drug not given: the Unknown-rate check was not run")
    print(f"observations written to {path}")
    return 0


def _report(args: argparse.Namespace) -> int:
    from dataguard.quality_report import write_report

    path = write_report(_out_dir(args), args.run_id, args.name)
    print(f"report written to {path}")
    return 0


def _validate(args: argparse.Namespace) -> int:
    use_duckdb = args.engine == "duckdb" or (
        args.engine is None and str(args.file).lower().endswith((".parquet", ".pq"))
    )
    if use_duckdb:
        return _validate_duckdb(args)
    if args.reference:
        raise ValueError("--reference needs the duckdb engine (--engine duckdb or a .parquet file)")
    thresholds = parse_thresholds(args.threshold)
    records = read_csv(args.file)
    guard = RuleDataGuard(
        args.rules_dir,
        thresholds=thresholds,
        enable_proposed=True if args.include_proposed else (args.enable_rule or False),
        drugname_policy=args.drugname_policy,
    )
    report = guard.validate_table(records, args.source, run_id=args.run_id)
    out = _out_dir(args)
    if args.format == "parquet":
        from dataguard.parquet_out import write_parquet_outputs

        paths = write_parquet_outputs(report, records, out)
    else:
        paths = write_outputs(report, records, out)
    counts = report.status_counts
    print(f"source: {args.source}   rows: {len(records)}   run: {report.run_id}")
    print(
        f"ACCEPTED: {counts['ACCEPTED']}   NEEDS_REVIEW: {counts['NEEDS_REVIEW']}"
        f"   REJECTED: {counts['REJECTED']}   quality score: {report.score}"
    )
    for rule_id, reason in report.skipped_reasons.items():
        print(f"skipped {rule_id}: {reason}")
    if report.proposed_off:
        print(
            f"proposed rules not enabled ({len(report.proposed_off)}): "
            + ", ".join(report.proposed_off)
        )
    print(f"outputs ({args.format}) in {out.resolve()}")
    for name, path in paths.items():
        print(f"  {name}: {path}")
    return 0


def _observe(args: argparse.Namespace) -> int:
    from dataguard import observations as obs
    from dataguard.parquet_out import write_observations

    rows: list[dict[str, Any]] = []
    drug = read_csv(args.drug) if args.drug else None
    if drug is not None and args.reac:
        rows += obs.report_count_difference(drug, read_csv(args.reac))
    if drug is not None and args.outc:
        rows += obs.outcome_coverage(drug, read_csv(args.outc))
    if drug is not None:
        rows += obs.drugname_separator_rate(drug)
        if args.separator:
            rows += obs.multi_ingredient_rate(drug, args.separator)
    if args.nadac and args.rxnorm_ndc and args.package:
        rows += obs.ndc_coverage(
            read_csv(args.nadac), read_csv(args.rxnorm_ndc), read_csv(args.package)
        )
    if not rows:
        raise ValueError("nothing to compute: give --drug and/or the NADAC/RxNorm/package files")
    run_id = args.run_id or new_run_id()
    for row in rows:
        print(
            f"{row['metric']}: {row['numerator']}/{row['denominator']} = {row['value']} "
            f"{row['note']}"
        )
    path = write_observations(rows, _out_dir(args), run_id, args.source)
    print(f"observations written to {path}  ({datetime.now(timezone.utc):%Y-%m-%d})")
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="dataguard")
    sub = parser.add_subparsers(dest="command", required=True)

    profile = sub.add_parser("profile", help="profile a CSV or Parquet file with DuckDB")
    profile.add_argument("file")
    profile.add_argument("--source", required=True, help="source name, e.g. stg_nadac")
    profile.add_argument("--key", help="comma separated columns that identify a row")
    profile.add_argument("--out", help="folder for outputs (default DATA_DIR/processed/dataguard)")
    profile.add_argument("--run-id")
    profile.add_argument("--json", action="store_true", help="also print the full report")
    profile.set_defaults(func=_profile)

    validate = sub.add_parser("validate", help="validate a CSV or Parquet file against the rules")
    validate.add_argument("file")
    validate.add_argument("--source", required=True, help="source name, e.g. stg_nadac")
    validate.add_argument("--out", help="folder for outputs (default DATA_DIR/processed/dataguard)")
    validate.add_argument("--format", choices=("parquet", "jsonl"), default="parquet")
    validate.add_argument("--rules-dir", default=None, help="folder with rule YAML files")
    validate.add_argument("--run-id")
    validate.add_argument(
        "--threshold",
        action="append",
        help="limit for a rule whose max is not set, e.g. --threshold "
        "stg_faers_drug.primaryid.max_group_size=NUMBER (repeatable)",
    )
    validate.add_argument(
        "--drugname-policy",
        choices=("accept", "review", "reject"),
        default="accept",
        help="empty drugname in FAERS events: accept (default, contract says nullable), "
        "review (NEEDS_REVIEW) or reject",
    )
    validate.add_argument(
        "--enable-rule", action="append", help="turn on one proposed rule by id (repeatable)"
    )
    validate.add_argument(
        "--include-proposed", action="store_true", help="turn on every proposed rule"
    )
    validate.add_argument(
        "--engine",
        choices=("python", "duckdb"),
        default=None,
        help="python (default for CSV, rows in memory) or duckdb (default for Parquet, "
        "for big files)",
    )
    validate.add_argument(
        "--reference",
        action="append",
        help="reference data for a referential rule: NAME=FILE, e.g. "
        "stg_faers_demo.primaryid=stg_faers_demo.parquet (duckdb engine, repeatable)",
    )
    validate.add_argument(
        "--reference-excluded",
        action="append",
        help="exclude parent rows listed by DataGuard row_index, NAME=REJECTED_ROWS_PARQUET",
    )
    validate.set_defaults(func=_validate)

    post = sub.add_parser("post-match", help="match rate and Unknown rate (post-match checks)")
    post.add_argument("--match-drug", help="match_drug CSV or Parquet")
    post.add_argument("--dim-drug", help="dim_drug CSV or Parquet (from M6, when it exists)")
    post.add_argument("--out", help="folder for outputs (default DATA_DIR/processed/dataguard)")
    post.add_argument("--run-id")
    post.set_defaults(func=_post_match)

    report = sub.add_parser("report", help="write a Markdown quality report from the outputs")
    report.add_argument("--run-id", action="append", help="only this run (repeatable)")
    report.add_argument("--name", default="quality_report", help="report file name")
    report.add_argument(
        "--out", help="folder with the outputs (default DATA_DIR/processed/dataguard)"
    )
    report.set_defaults(func=_report)

    observe = sub.add_parser("observe", help="compute the seed-check observation metrics")
    observe.add_argument("--source", default="faers_nadac_observations")
    observe.add_argument("--drug", help="stg_faers_drug CSV")
    observe.add_argument("--reac", help="stg_faers_reac CSV")
    observe.add_argument("--outc", help="stg_faers_outc CSV")
    observe.add_argument("--separator", help="prod_ai separator for the multi-ingredient rate")
    observe.add_argument("--nadac", help="stg_nadac CSV")
    observe.add_argument("--rxnorm-ndc", help="stg_rxnorm_ndc CSV")
    observe.add_argument("--package", help="stg_ndc_package CSV")
    observe.add_argument("--out", help="folder for outputs (default DATA_DIR/processed/dataguard)")
    observe.add_argument("--run-id")
    observe.set_defaults(func=_observe)

    args = parser.parse_args(argv)
    try:
        return args.func(args)
    except (OSError, ValueError, RuntimeError) as error:
        print(f"error: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
