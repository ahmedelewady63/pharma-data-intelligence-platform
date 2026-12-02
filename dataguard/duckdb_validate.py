"""Validate a big Parquet or CSV file with DuckDB, with the same rules and results as the engine.

`RuleDataGuard.validate_table` holds every row in Python memory, which does not work for a table
like stg_faers_drug (tens of millions of rows). This module runs the SAME YAML rules as SQL inside
DuckDB (DuckDB spills to disk, so the file does not have to fit in memory) and writes the same
output tables as `parquet_out` (rejected, needs-review, incident log, quality metrics, summary).

Same decisions as the engine (tests/test_dataguard_duckdb_validate.py compares them row by row):
  * a missing value (NULL or blank text) is only checked by not_null; other rules skip it
  * any error issue -> REJECTED, only warnings -> NEEDS_REVIEW, none -> ACCEPTED
  * record score = 100 - 25 per error - 5 per warning, never below 0 (dataguard/scoring.py)
  * table score = weighted pass rate by quality dimension (dataguard/scoring.py)
  * unique: the first row of a key passes, later copies fail; group size counts all rows of a key
  * rules marked proposed stay off, and a group-size rule with no limit is skipped and reported

Known differences from the Python engine (stated, not hidden):
  * issue message TEXT is written in SQL and is not word for word the same as the engine's
  * a CSV is read as text (like the engine does); for Parquet the column types are used as they are
  * boolean columns are not supported by range rules
  * a source with no rules raises an error instead of giving a "no rules" warning to every row
"""

from __future__ import annotations

import json
import tempfile
from collections.abc import Collection, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from dataguard.engine import DATE_FORMATS, RuleDataGuard, new_run_id
from dataguard.parquet_out import TABLES, _safe, default_out_dir
from dataguard.rules import TABLE_ONLY, Rule
from dataguard.scoring import ERROR_PENALTY, WARNING_PENALTY, table_score


def _duckdb() -> Any:
    try:
        import duckdb
    except ImportError as error:  # pragma: no cover - depends on the environment
        raise RuntimeError(
            "duckdb is not installed. Run: pip install -r requirements/dataguard.txt"
        ) from error
    return duckdb


def _q(name: str) -> str:
    """Quote a column name for SQL."""
    return '"' + name.replace('"', '""') + '"'


def _lit(text: str) -> str:
    """A SQL text literal."""
    return "'" + str(text).replace("'", "''") + "'"


@dataclass
class FileRuleStats:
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
class FileReport:
    source: str
    run_id: str
    rows: int
    accepted: int
    needs_review: int
    rejected: int
    score: float | None
    rule_stats: dict[str, FileRuleStats] = field(default_factory=dict)
    skipped_reasons: dict[str, str] = field(default_factory=dict)
    proposed_off: list[str] = field(default_factory=list)
    paths: dict[str, Path] = field(default_factory=dict)

    @property
    def status_counts(self) -> dict[str, int]:
        return {
            "ACCEPTED": self.accepted,
            "NEEDS_REVIEW": self.needs_review,
            "REJECTED": self.rejected,
        }


# DuckDB reads an empty CSV cell as NULL by default. The Python engine reads it as "" (blank text).
# Both count as missing, but record ids differ, so a text no cell has is used as the NULL marker.
CSV_NULL = "__dataguard_no_null__"


def _source_sql(path: str | Path) -> str:
    p = str(path)
    if p.lower().endswith((".parquet", ".pq")):
        return (
            f"SELECT * EXCLUDE (file_row_number), file_row_number AS __row "
            f"FROM read_parquet({_lit(p)}, file_row_number = true)"
        )
    return (
        f"SELECT *, (row_number() OVER ()) - 1 AS __row "
        f"FROM read_csv({_lit(p)}, header = true, all_varchar = true, nullstr = {_lit(CSV_NULL)})"
    )


def _reference_sql(
    path: str | Path, column: str, excluded_rows: str | Path | None = None
) -> str:
    p = str(path)
    reader = (
        f"read_parquet({_lit(p)})"
        if p.lower().endswith((".parquet", ".pq"))
        else f"read_csv({_lit(p)}, header = true, all_varchar = true, nullstr = {_lit(CSV_NULL)})"
    )
    if excluded_rows is None:
        return (
            f"SELECT DISTINCT CAST({_q(column)} AS VARCHAR) AS k FROM {reader} "
            f"WHERE {_q(column)} IS NOT NULL"
        )
    if p.lower().endswith((".parquet", ".pq")):
        source = f"read_parquet({_lit(p)}, file_row_number = true)"
        excluded = f"read_parquet({_lit(excluded_rows)})"
        return (
            f"SELECT DISTINCT CAST(src.{_q(column)} AS VARCHAR) AS k FROM {source} src "
            f"WHERE src.{_q(column)} IS NOT NULL AND NOT EXISTS "
            f"(SELECT 1 FROM {excluded} bad WHERE bad.row_index = src.file_row_number)"
        )
    raise ValueError("reference exclusions are supported for Parquet files only")


class _Builder:
    """Builds the SQL for each rule on the view `t` (all columns plus __row)."""

    def __init__(self, columns: Collection[str]) -> None:
        self.columns = set(columns)

    def val(self, name: str | None) -> str:
        if name is None or name not in self.columns:
            return "CAST(NULL AS VARCHAR)"
        return f"t.{_q(name)}"

    def missing(self, name: str | None) -> str:
        v = self.val(name)
        return f"({v} IS NULL OR trim(CAST({v} AS VARCHAR)) = '')"

    def present(self, name: str | None) -> str:
        return f"(NOT {self.missing(name)})"

    def parsed_date(self, name: str, formats: list[str]) -> str:
        v = self.val(name)
        text = f"trim(CAST({v} AS VARCHAR))"
        # a real DATE/TIMESTAMP column is already a date, text is tried in each format
        tries = ", ".join(f"try_strptime({text}, {_lit(f)})" for f in formats)
        return f"CAST(coalesce(CASE WHEN typeof({v}) IN ('DATE','TIMESTAMP','TIMESTAMP WITH TIME ZONE') THEN CAST({v} AS TIMESTAMP) END, {tries}) AS DATE)"  # noqa: E501

    def number(self, name: str) -> str:
        return f"try_cast({self.val(name)} AS DOUBLE)"


def _record_rule_sql(rule: Rule, b: _Builder) -> tuple[str, str, str]:
    """Return (applies, fails, message) SQL expressions for a per-record rule."""
    name = rule.field
    v = b.val(name)
    if rule.type == "not_null":
        return "true", b.missing(name), _lit("value is missing")
    applies = b.present(name)
    if rule.type == "regex":
        pattern = rule.params["pattern"]
        return (
            applies,
            f"(NOT regexp_matches(CAST({v} AS VARCHAR), {_lit(pattern)}))",
            f"'value ' || CAST({v} AS VARCHAR) || ' does not match the pattern ' || {_lit(pattern)}",  # noqa: E501
        )
    if rule.type == "set_in":
        values = ", ".join(_lit(str(x)) for x in rule.params["values"])
        return (
            applies,
            f"(CAST({v} AS VARCHAR) NOT IN ({values}))",
            f"'value ' || CAST({v} AS VARCHAR) || ' is not one of the allowed values'",
        )
    if rule.type == "range":
        n = b.number(name)
        low = rule.params.get("min")
        high = rule.params.get("max")
        low_excl = rule.params.get("min_exclusive")
        parts = [f"{n} IS NULL", f"isnan({n})"]
        if low is not None:
            parts.append(f"{n} < {float(low)!r}")
        if low_excl is not None:
            parts.append(f"NOT ({n} > {float(low_excl)!r})")
        if high is not None:
            parts.append(f"{n} > {float(high)!r}")
        return (
            applies,
            "(" + " OR ".join(parts) + ")",
            f"'value ' || CAST({v} AS VARCHAR) || ' is not a number inside the allowed range'",
        )
    if rule.type == "date":
        formats = list(rule.params.get("formats", DATE_FORMATS))
        return (
            applies,
            f"({b.parsed_date(name, formats)} IS NULL)",
            f"'value ' || CAST({v} AS VARCHAR) || ' is not a valid date'",
        )
    if rule.type == "date_range":
        parsed = b.parsed_date(name, list(rule.params.get("formats", DATE_FORMATS)))
        bounds: list[str] = []
        if rule.params.get("min"):
            bounds.append(f"{parsed} < CAST({_lit(rule.params['min'])} AS DATE)")
        if str(rule.params.get("max", "")).lower() == "today":
            bounds.append(f"{parsed} > CURRENT_DATE")
        elif rule.params.get("max"):
            bounds.append(f"{parsed} > CAST({_lit(rule.params['max'])} AS DATE)")
        return (
            f"({applies} AND {parsed} IS NOT NULL)",
            "(" + " OR ".join(bounds) + ")",
            f"'date ' || CAST({parsed} AS VARCHAR) || ' is outside the accepted range'",
        )
    if rule.type == "date_order":
        other = rule.params["not_after"]
        formats = list(rule.params.get("formats", DATE_FORMATS))
        first = b.parsed_date(name, formats)
        second = b.parsed_date(other, formats)
        both = (
            f"({applies} AND {b.present(other)} AND {first} IS NOT NULL AND {second} IS NOT NULL)"
        )
        return (
            both,
            f"({first} > {second})",
            f"{_lit(str(name) + ' ')} || CAST({first} AS VARCHAR) || ' is after {other} ' || CAST({second} AS VARCHAR)",  # noqa: E501
        )
    raise ValueError(f"{rule.id}: {rule.type} is not a per-record rule")


def validate_file(
    path: str | Path,
    source: str,
    *,
    rules_dir: str | Path | None = None,
    thresholds: Mapping[str, int] | None = None,
    enable_proposed: bool | Collection[str] = False,
    drugname_policy: str = "accept",
    references: Mapping[str, str | Path] | None = None,
    reference_exclusions: Mapping[str, str | Path] | None = None,
    run_id: str | None = None,
    out_dir: str | Path | None = None,
    write: bool = True,
    now: datetime | None = None,
    memory_limit: str = "1GB",
) -> FileReport:
    """Validate one Parquet or CSV file. `references` maps a rule's reference name
    (for example "stg_faers_demo.primaryid") to a Parquet/CSV file holding that column."""
    duckdb = _duckdb()
    guard = RuleDataGuard(
        rules_dir,
        thresholds=thresholds,
        enable_proposed=enable_proposed,
        drugname_policy=drugname_policy,
    )
    source_rules = guard.rules.get(source.lower())
    if source_rules is None:
        raise ValueError(f"no rules exist for source {source!r}")
    run_id = run_id or new_run_id()
    stamp = (now or datetime.now(timezone.utc)).isoformat(timespec="seconds")
    con = duckdb.connect()
    tmp = Path(tempfile.gettempdir()) / "dataguard_duckdb_tmp"
    tmp.mkdir(parents=True, exist_ok=True)
    con.execute(f"SET temp_directory = {_lit(str(tmp))}")
    con.execute(f"SET memory_limit = {_lit(memory_limit)}")
    con.execute("SET preserve_insertion_order = false")
    try:
        con.execute(f"CREATE VIEW t AS {_source_sql(path)}")
        columns = [r[0] for r in con.execute("DESCRIBE t").fetchall()]
        b = _Builder(columns)
        total = con.execute("SELECT count(*) FROM t").fetchone()[0]

        off = [
            r.id for r in source_rules.rules if r.status == "proposed" and r.id not in guard.enabled
        ]
        active = [r for r in source_rules.rules if r.id not in off]
        skipped: dict[str, str] = {}
        runnable: list[Rule] = []
        refs = dict(references or {})
        for rule in active:
            if rule.type == "max_group_size" and guard._limit(rule) is None:
                skipped[rule.id] = "limit not set (max is null); set it after profiling"
            elif rule.type == "referential" and rule.params["reference"] not in refs:
                skipped[rule.id] = f"reference data {rule.params['reference']} not supplied"
            else:
                runnable.append(rule)

        con.execute(
            "CREATE TEMP TABLE issues (__row BIGINT, rule_id VARCHAR, field VARCHAR, "
            "severity VARCHAR, message VARCHAR)"
        )
        stats: dict[str, FileRuleStats] = {}
        for index, rule in enumerate(runnable):
            st = FileRuleStats(rule)
            stats[rule.id] = st
            if rule.type in TABLE_ONLY or rule.type == "referential":
                select = _special_rule_sql(
                    con, rule, b, refs, reference_exclusions or {}, guard, index
                )
                checked_sql, fail_sql = select
            else:
                applies, fails, message = _record_rule_sql(rule, b)
                checked_sql = f"SELECT count(*) FROM t WHERE {applies}"
                fail_sql = (
                    f"SELECT t.__row AS __row, {message} AS message FROM t "
                    f"WHERE {applies} AND coalesce({fails}, false)"
                )
            st.checked = con.execute(checked_sql).fetchone()[0]
            con.execute(
                f"INSERT INTO issues SELECT __row, {_lit(rule.id)}, "
                f"{_lit(rule.field) if rule.field else 'NULL'}, {_lit(rule.severity)}, "
                f"message FROM ({fail_sql})"
            )
            st.failed = con.execute(
                "SELECT count(*) FROM issues WHERE rule_id = ?", [rule.id]
            ).fetchone()[0]
            st.not_applicable = total - st.checked

        # per-row decision
        con.execute(
            f"""
            CREATE TEMP TABLE row_result AS
            SELECT __row,
                   count(*) FILTER (WHERE severity = 'error') AS errors,
                   count(*) FILTER (WHERE severity = 'warning') AS warnings,
                   greatest(0.0, 100.0
                       - {ERROR_PENALTY} * count(*) FILTER (WHERE severity = 'error')
                       - {WARNING_PENALTY} * count(*) FILTER (WHERE severity = 'warning')
                   ) AS quality_score,
                   list(rule_id ORDER BY rule_id) AS rule_ids,
                   list(message ORDER BY rule_id) AS reasons
            FROM issues GROUP BY __row
            """
        )
        rej, rev = con.execute(
            "SELECT count(*) FILTER (WHERE errors > 0), "
            "count(*) FILTER (WHERE errors = 0 AND warnings > 0) FROM row_result"
        ).fetchone()
        accepted = total - rej - rev

        dims: dict[str, tuple[int, int]] = {}
        for st in stats.values():
            c, f = dims.get(st.rule.dimension, (0, 0))
            dims[st.rule.dimension] = (c + st.checked, f + st.failed)
        report = FileReport(
            source=source,
            run_id=run_id,
            rows=total,
            accepted=accepted,
            needs_review=rev,
            rejected=rej,
            score=table_score(dims),
            rule_stats=stats,
            skipped_reasons=skipped,
            proposed_off=off,
        )
        if write:
            report.paths = _write_outputs(
                con, report, source_rules.id_fields, columns, out_dir, stamp
            )
        return report
    finally:
        con.close()


def _special_rule_sql(
    con: Any,
    rule: Rule,
    b: _Builder,
    refs: Mapping[str, str | Path],
    reference_exclusions: Mapping[str, str | Path],
    guard: RuleDataGuard,
    index: int,
) -> tuple[str, str]:
    if rule.type == "referential":
        name = rule.params["reference"]
        _, _, column = name.rpartition(".")
        con.execute(
            f"CREATE TEMP TABLE ref_{index} AS "
            f"{_reference_sql(refs[name], column, reference_exclusions.get(name))}"
        )
        applies = b.present(rule.field)
        v = b.val(rule.field)
        return (
            f"SELECT count(*) FROM t WHERE {applies}",
            f"SELECT t.__row AS __row, 'value ' || CAST({v} AS VARCHAR) || ' not found in {name}' AS message "  # noqa: E501
            f"FROM t WHERE {applies} AND NOT EXISTS "
            f"(SELECT 1 FROM ref_{index} r WHERE r.k = CAST({v} AS VARCHAR))",
        )
    if rule.type == "unique":
        fields = rule.params["fields"]
        ok = " AND ".join(b.present(f) for f in fields)
        keys = ", ".join(f"CAST({b.val(f)} AS VARCHAR)" for f in fields)
        label = ", ".join(fields)
        return (
            f"SELECT count(*) FROM t WHERE {ok}",
            f"SELECT __row, 'duplicate key ({label})' AS message FROM ("
            f"SELECT t.__row AS __row, row_number() OVER (PARTITION BY {keys} ORDER BY t.__row) AS n "  # noqa: E501
            f"FROM t WHERE {ok}) WHERE n > 1",
        )
    if rule.type == "max_group_size":
        name = rule.params["key"]
        limit = guard._limit(rule)
        ok = b.present(name)
        key = f"CAST({b.val(name)} AS VARCHAR)"
        return (
            f"SELECT count(*) FROM t WHERE {ok}",
            f"SELECT __row, '{name} appears in ' || size || ' rows, more than {int(limit)}' AS message FROM ("  # noqa: E501
            f"SELECT t.__row AS __row, count(*) OVER (PARTITION BY {key}) AS size "
            f"FROM t WHERE {ok}) WHERE size > {int(limit)}",
        )
    raise ValueError(f"{rule.id}: unsupported rule type {rule.type}")


def _record_id_sql(columns: list[str], id_fields: tuple[str, ...]) -> str:
    """Same as common.interfaces.record_id plus the id_fields fallback of the engine."""

    def col(name: str) -> str:
        return f"CAST(t.{_q(name)} AS VARCHAR)" if name in columns else "CAST(NULL AS VARCHAR)"

    primary = f"coalesce(nullif({col('event_id')}, ''), nullif({col('primaryid')}, ''), '')"
    if not id_fields:
        return primary
    parts = " || '|' || ".join(
        f"coalesce({col(name)}, 'None')" if name in columns else "''" for name in id_fields
    )
    return f"CASE WHEN {primary} = '' THEN {parts} ELSE {primary} END"


def _copy(con: Any, query: str, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        raise FileExistsError(f"{path} already exists; use a new run id")
    con.execute(f"COPY ({query}) TO {_lit(str(path))} (FORMAT PARQUET)")


def _write_outputs(
    con: Any,
    report: FileReport,
    id_fields: tuple[str, ...],
    columns: list[str],
    out_dir: str | Path | None,
    stamp: str,
) -> dict[str, Path]:
    folder = Path(out_dir) if out_dir is not None else default_out_dir()
    name = f"{_safe(report.run_id)}__{_safe(report.source)}.parquet"
    paths = {table: folder / table / name for table in TABLES[:5]}
    rid = _record_id_sql(columns, id_fields)
    original = "to_json(t)"
    head = f"{_lit(report.run_id)} AS run_id, {_lit(report.source)} AS source, {_lit(stamp)} AS timestamp"  # noqa: E501

    def rows(status_filter: str, status: str) -> str:
        return (
            f"SELECT {head}, CAST(t.__row AS BIGINT) AS row_index, {rid} AS record_id, "
            f"{_lit(status)} AS status, CAST(r.quality_score AS DOUBLE) AS quality_score, "
            f"r.rule_ids AS rule_ids, r.reasons AS reasons, CAST({original} AS VARCHAR) AS original_record "  # noqa: E501
            f"FROM row_result r JOIN t ON t.__row = r.__row WHERE {status_filter} ORDER BY t.__row"
        )

    _copy(con, rows("r.errors > 0", "REJECTED"), paths["rejected_records"])
    _copy(
        con, rows("r.errors = 0 AND r.warnings > 0", "NEEDS_REVIEW"), paths["needs_review_records"]
    )
    _copy(
        con,
        f"SELECT {head}, CAST(t.__row AS BIGINT) AS row_index, {rid} AS record_id, "
        f"i.rule_id AS rule_id, i.field AS field, i.severity AS severity, i.message AS message "
        f"FROM issues i JOIN t ON t.__row = i.__row ORDER BY t.__row, i.rule_id",
        paths["incident_log"],
    )
    metric_rows = [
        (
            report.run_id,
            report.source,
            rid_,
            st.rule.type,
            st.rule.severity,
            st.rule.dimension,
            st.checked,
            st.failed,
            st.not_applicable,
            st.pass_rate,
        )
        for rid_, st in report.rule_stats.items()
    ]
    con.execute(
        "CREATE TEMP TABLE metrics (run_id VARCHAR, source VARCHAR, rule_id VARCHAR, rule_type VARCHAR, "  # noqa: E501
        "severity VARCHAR, dimension VARCHAR, checked BIGINT, failed BIGINT, not_applicable BIGINT, "  # noqa: E501
        "pass_rate DOUBLE)"
    )
    if metric_rows:
        con.executemany("INSERT INTO metrics VALUES (?,?,?,?,?,?,?,?,?,?)", metric_rows)
    _copy(con, "SELECT * FROM metrics", paths["quality_metrics"])
    skipped = list(report.skipped_reasons)
    con.execute(
        "CREATE TEMP TABLE summary (run_id VARCHAR, source VARCHAR, timestamp VARCHAR, rows BIGINT, "  # noqa: E501
        "accepted BIGINT, needs_review BIGINT, rejected BIGINT, table_score DOUBLE, "
        "skipped_rules VARCHAR[], skipped_reasons VARCHAR)"
    )
    con.execute(
        "INSERT INTO summary VALUES (?,?,?,?,?,?,?,?,?,?)",
        [
            report.run_id,
            report.source,
            stamp,
            report.rows,
            report.accepted,
            report.needs_review,
            report.rejected,
            report.score,
            skipped,
            json.dumps(report.skipped_reasons, ensure_ascii=False),
        ],
    )
    _copy(con, "SELECT * FROM summary", paths["quality_summary"])
    return paths
