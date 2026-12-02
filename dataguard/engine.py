"""Rule engine: one function for one record (streaming) and one for a whole table (batch).

Both use the same rule code, so the same record gets the same result either way, except
that table-only rules (unique, max_group_size) need the whole table and are skipped for a
single record.
"""

from __future__ import annotations

import math
import re
from collections import Counter
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from functools import lru_cache
from pathlib import Path
from typing import Any

from common.interfaces import Issue, QualityStatus, ValidationResult, record_id
from dataguard.profiling import is_missing, typed_key
from dataguard.rules import TABLE_ONLY, Rule, SourceRules, load_rules
from dataguard.scoring import decide_status, record_score, table_score

NO_RULES_ID = "dataguard.no_rules_for_source"
# Date formats the project uses: ISO dates and NADAC's M/D/YYYY (contracts.yaml, NADAC notes).
DATE_FORMATS = ("%Y-%m-%d", "%m/%d/%Y")


def parse_date(value: Any, formats: Sequence[str] = DATE_FORMATS) -> date | None:
    """Return a date for a date/datetime or a text in one of the formats, else None."""
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value).strip()
    for fmt in formats:
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    return None


@lru_cache(maxsize=256)
def _regex(pattern: str) -> re.Pattern[str]:
    return re.compile(pattern)


def evaluate_record_rule(
    rule: Rule, record: dict[str, Any], references: Mapping[str, set[str]]
) -> tuple[bool, str | None]:
    """Check one rule on one record. Returns (ran, problem).

    ran is False when the rule does not apply (the value is missing and the rule is not
    not_null, because a missing value is the not_null rule's job). problem is None when
    the record passes.
    """
    value = record.get(rule.field) if rule.field else None
    if rule.type == "not_null":
        return True, ("value is missing" if is_missing(value) else None)
    if is_missing(value):
        return False, None
    if rule.type == "regex":
        pattern = rule.params["pattern"]
        if _regex(pattern).search(str(value)):
            return True, None
        return True, f"value {value!r} does not match the pattern {pattern}"
    if rule.type == "set_in":
        allowed = {str(v) for v in rule.params["values"]}
        if str(value) in allowed:
            return True, None
        return True, f"value {value!r} is not one of {sorted(allowed)}"
    if rule.type == "range":
        return True, _range_problem(rule, value)
    if rule.type == "date":
        formats = rule.params.get("formats", DATE_FORMATS)
        if parse_date(value, formats) is not None:
            return True, None
        return True, f"value {value!r} is not a valid date (formats {list(formats)})"
    if rule.type == "date_range":
        parsed = parse_date(value, rule.params.get("formats", DATE_FORMATS))
        if parsed is None:
            return False, None
        low = parse_date(rule.params.get("min")) if rule.params.get("min") else None
        high_value = rule.params.get("max")
        high = date.today() if str(high_value).lower() == "today" else (
            parse_date(high_value) if high_value else None
        )
        if low is not None and parsed < low:
            return True, f"value {parsed} is before the minimum date {low}"
        if high is not None and parsed > high:
            return True, f"value {parsed} is after the maximum date {high}"
        return True, None
    if rule.type == "date_order":
        return _date_order(rule, record, value)
    if rule.type == "referential":
        if str(value) in references[rule.params["reference"]]:
            return True, None
        return True, f"value {value!r} not found in {rule.params['reference']}"
    raise ValueError(f"{rule.id}: {rule.type} is not a per-record rule")


def _date_order(rule: Rule, record: dict[str, Any], value: Any) -> tuple[bool, str | None]:
    other_name = rule.params["not_after"]
    other = record.get(other_name)
    if is_missing(other):
        return False, None
    formats = rule.params.get("formats", DATE_FORMATS)
    first = parse_date(value, formats)
    second = parse_date(other, formats)
    if first is None or second is None:
        # an unreadable date is reported by the date rule of that field, not twice
        return False, None
    if first > second:
        return True, f"{rule.field} {first} is after {other_name} {second}"
    return True, None


def _range_problem(rule: Rule, value: Any) -> str | None:
    try:
        if isinstance(value, bool):
            raise ValueError
        number = float(value)
    except (TypeError, ValueError):
        return f"value {value!r} is not a number"
    if math.isnan(number):
        return "value is not a number (NaN)"
    low = rule.params.get("min")
    high = rule.params.get("max")
    low_excl = rule.params.get("min_exclusive")
    if low is not None and number < low:
        return f"value {value!r} is below the minimum {low}"
    if low_excl is not None and not number > low_excl:
        return f"value {value!r} must be greater than {low_excl}"
    if high is not None and number > high:
        return f"value {value!r} is above the maximum {high}"
    return None


def evaluate_table_rule(
    rule: Rule, records: Sequence[dict[str, Any]], limit: int | None = None
) -> tuple[int, dict[int, str]]:
    """Check a table-only rule. Returns (rows checked, {row index: problem})."""
    failures: dict[int, str] = {}
    checked = 0
    if rule.type == "unique":
        fields = rule.params["fields"]
        seen: set[tuple[tuple[str, str], ...]] = set()
        for index, record in enumerate(records):
            values = [record.get(name) for name in fields]
            if any(is_missing(v) for v in values):
                continue
            checked += 1
            key = tuple(typed_key(v) for v in values)
            if key in seen:
                failures[index] = f"duplicate key {dict(zip(fields, values, strict=False))}"
            else:
                seen.add(key)
        return checked, failures
    if rule.type == "max_group_size":
        name = rule.params["key"]
        if limit is None:
            raise ValueError(f"{rule.id}: no limit set")
        counts = Counter(typed_key(r.get(name)) for r in records if not is_missing(r.get(name)))
        for index, record in enumerate(records):
            value = record.get(name)
            if is_missing(value):
                continue
            checked += 1
            size = counts[typed_key(value)]
            if size > limit:
                failures[index] = f"{name}={value!r} appears in {size} rows, more than {limit}"
        return checked, failures
    raise ValueError(f"{rule.id}: {rule.type} is not a table rule")


@dataclass
class RuleStats:
    rule: Rule
    checked: int = 0
    failed: int = 0
    not_applicable: int = 0

    @property
    def pass_rate(self) -> float | None:
        if self.checked == 0:
            return None
        return round((self.checked - self.failed) / self.checked, 4)


@dataclass
class TableReport:
    source: str
    run_id: str
    results: list[ValidationResult]
    rule_stats: dict[str, RuleStats] = field(default_factory=dict)
    skipped_rules: list[str] = field(default_factory=list)
    skipped_reasons: dict[str, str] = field(default_factory=dict)
    proposed_off: list[str] = field(default_factory=list)
    score: float | None = None

    @property
    def status_counts(self) -> dict[str, int]:
        counts = {status.value: 0 for status in QualityStatus}
        for result in self.results:
            counts[result.status.value] += 1
        return counts


def new_run_id() -> str:
    return "run-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def _prepare_references(
    references: Mapping[str, Collection[Any]] | None,
) -> dict[str, set[str]]:
    return {name: {str(v) for v in values} for name, values in (references or {}).items()}


DRUGNAME_POLICIES = {
    "accept": None,
    "review": "faers.drugname.not_null_review",
    "reject": "faers.drugname.not_null_interface_test",
}


class RuleDataGuard:
    """DataGuard that reads its rules from YAML. Implements the DataGuard protocol."""

    def __init__(
        self,
        rules_dir: str | Path | None = None,
        references: Mapping[str, Collection[Any]] | None = None,
        thresholds: Mapping[str, int] | None = None,
        enable_proposed: bool | Collection[str] = False,
        drugname_policy: str = "accept",
    ) -> None:
        """thresholds maps a max_group_size rule id to its limit (overrides the YAML value).

        Rules marked `status: proposed` are off by default. enable_proposed=True turns all of
        them on; a collection of rule ids turns on only those. drugname_policy decides what an
        empty drugname means for FAERS events: "accept" (default, the contract says nullable),
        "review" (warning, NEEDS_REVIEW) or "reject" (error, REJECTED, what MockDataGuard does).
        """
        self.rules = load_rules(rules_dir)
        self.references = _prepare_references(references)
        self.thresholds = dict(thresholds or {})
        all_ids = {r.id for source in self.rules.values() for r in source.rules}
        unknown = sorted(set(self.thresholds) - all_ids)
        if unknown:
            raise ValueError(f"thresholds for unknown rule id(s): {unknown}")
        if drugname_policy not in DRUGNAME_POLICIES:
            raise ValueError(f"drugname_policy must be one of {sorted(DRUGNAME_POLICIES)}")
        proposed = {r.id for s in self.rules.values() for r in s.rules if r.status == "proposed"}
        if enable_proposed is True:
            wanted = set(proposed)
        elif enable_proposed is False:
            wanted = set()
        else:
            wanted = set(enable_proposed)
            bad = sorted(wanted - proposed)
            if bad:
                raise ValueError(f"not a proposed rule id (or unknown): {bad}")
        policy_rule = DRUGNAME_POLICIES[drugname_policy]
        if policy_rule:
            wanted.add(policy_rule)
        self.enabled = wanted

    # --- DataGuard protocol (common/interfaces.py) ---

    def validate(self, record: dict[str, Any], source: str) -> ValidationResult:
        report = self._run([record], source, table_rules=False)
        return report.results[0]

    def validate_batch(
        self, records: Sequence[dict[str, Any]], source: str
    ) -> list[ValidationResult]:
        return self.validate_table(records, source).results

    # --- Table version with the details DataGuard outputs need ---

    def validate_table(
        self,
        records: Sequence[dict[str, Any]],
        source: str,
        run_id: str | None = None,
        references: Mapping[str, Collection[Any]] | None = None,
    ) -> TableReport:
        refs = dict(self.references)
        refs.update(_prepare_references(references))
        return self._run(records, source, table_rules=True, run_id=run_id, references=refs)

    def _run(
        self,
        records: Sequence[dict[str, Any]],
        source: str,
        table_rules: bool,
        run_id: str | None = None,
        references: Mapping[str, set[str]] | None = None,
    ) -> TableReport:
        run_id = run_id or new_run_id()
        refs = self.references if references is None else references
        source_rules = self.rules.get(source.lower())
        if source_rules is None:
            return self._no_rules(records, source, run_id)

        record_rules: list[Rule] = []
        table_only: list[Rule] = []
        skipped: dict[str, str] = {}
        off = [
            r.id for r in source_rules.rules if r.status == "proposed" and r.id not in self.enabled
        ]
        active_rules = [r for r in source_rules.rules if r.id not in off]
        for rule in active_rules:
            if rule.type in TABLE_ONLY:
                if not table_rules:
                    skipped[rule.id] = "needs the whole table (not run on a single record)"
                elif rule.type == "max_group_size" and self._limit(rule) is None:
                    skipped[rule.id] = "limit not set (max is null); set it after profiling"
                else:
                    table_only.append(rule)
            elif rule.type == "referential" and rule.params["reference"] not in refs:
                skipped[rule.id] = f"reference data {rule.params['reference']} not supplied"
            else:
                record_rules.append(rule)

        stats = {r.id: RuleStats(r) for r in active_rules}
        row_issues: list[list[Issue]] = [[] for _ in records]
        for index, record in enumerate(records):
            for rule in record_rules:
                ran, problem = evaluate_record_rule(rule, record, refs)
                if not ran:
                    stats[rule.id].not_applicable += 1
                    continue
                stats[rule.id].checked += 1
                if problem:
                    stats[rule.id].failed += 1
                    row_issues[index].append(_issue(rule, problem))
        for rule in table_only:
            checked, failures = evaluate_table_rule(rule, records, self._limit(rule))
            stats[rule.id].checked = checked
            stats[rule.id].failed = len(failures)
            stats[rule.id].not_applicable = len(records) - checked
            for index, problem in failures.items():
                row_issues[index].append(_issue(rule, problem))

        results = [
            self._result(record, index, issues, source_rules)
            for index, (record, issues) in enumerate(zip(records, row_issues, strict=False))
        ]
        ran_stats = {rid: s for rid, s in stats.items() if rid not in skipped}
        return TableReport(
            source=source,
            run_id=run_id,
            results=results,
            rule_stats=ran_stats,
            skipped_rules=list(skipped),
            skipped_reasons=skipped,
            proposed_off=off,
            score=_table_score(ran_stats),
        )

    def _limit(self, rule: Rule) -> int | None:
        return self.thresholds.get(rule.id, rule.params.get("max"))

    @staticmethod
    def _result(
        record: dict[str, Any], index: int, issues: list[Issue], source_rules: SourceRules
    ) -> ValidationResult:
        rid = record_id(record)
        if not rid and source_rules.id_fields:
            parts = [str(record.get(name, "")) for name in source_rules.id_fields]
            rid = "|".join(parts)
        return ValidationResult(
            record_id=rid,
            status=decide_status(issues),
            issues=tuple(issues),
            quality_score=record_score(issues),
        )

    @staticmethod
    def _no_rules(records: Sequence[dict[str, Any]], source: str, run_id: str) -> TableReport:
        issue = Issue(NO_RULES_ID, None, f"no rules exist for source {source!r}", "warning")
        results = [
            ValidationResult(
                record_id=record_id(record),
                status=decide_status([issue]),
                issues=(issue,),
                quality_score=record_score([issue]),
            )
            for record in records
        ]
        return TableReport(source=source, run_id=run_id, results=results)


def _issue(rule: Rule, problem: str) -> Issue:
    message = f"{rule.message}: {problem}" if rule.message else problem
    return Issue(rule.id, rule.field, message, rule.severity)


def _table_score(stats: Mapping[str, RuleStats]) -> float | None:
    dims: dict[str, tuple[int, int]] = {}
    for item in stats.values():
        checked, failed = dims.get(item.rule.dimension, (0, 0))
        dims[item.rule.dimension] = (checked + item.checked, failed + item.failed)
    return table_score(dims)
