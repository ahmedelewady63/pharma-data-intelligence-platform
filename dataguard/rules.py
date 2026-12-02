"""Load DataGuard rules from YAML. Rules are data, not code.

One YAML file per source. Format (see dataguard/README.md):

    source: stg_nadac
    id_fields: [ndc, effective_date]      # optional, used to name a record in logs
    rules:
      - id: stg_nadac.ndc.not_null        # unique across ALL files
        field: ndc
        type: not_null                    # not_null | regex | range | set_in | unique
        severity: error                   #   | referential | max_group_size
"""

from __future__ import annotations

import dataclasses
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

RULE_TYPES = (
    "not_null",
    "regex",
    "range",
    "set_in",
    "date",
    "date_range",
    "date_order",
    "unique",
    "referential",
    "max_group_size",
)
SEVERITIES = ("error", "warning")
# Rules that need the whole table (they cannot run on one streaming record).
TABLE_ONLY = ("unique", "max_group_size")
# Quality dimension of each rule type, used by the batch score.
DIMENSION = {
    "not_null": "completeness",
    "regex": "validity",
    "range": "validity",
    "set_in": "validity",
    "date": "validity",
    "date_range": "validity",
    "date_order": "consistency",
    "unique": "uniqueness",
    "referential": "consistency",
    "max_group_size": "consistency",
}
PARAMS = {
    "not_null": (),
    "regex": ("pattern",),
    "range": ("min", "max", "min_exclusive"),
    "set_in": ("values",),
    "date": ("formats",),
    "date_range": ("min", "max", "formats"),
    "date_order": ("not_after", "formats"),
    "unique": ("fields",),
    "referential": ("reference",),
    "max_group_size": ("key", "max"),
}
# "max" of a max_group_size rule must be written, but may be null: null means "not set yet",
# and the rule is skipped (and reported) until someone sets a limit.
REQUIRED = {
    "regex": ("pattern",),
    "set_in": ("values",),
    "date_order": ("not_after",),
    "unique": ("fields",),
    "referential": ("reference",),
    "max_group_size": ("key",),
}
COMMON_KEYS = ("id", "field", "type", "severity", "message", "status")
# "proposed" rules are not contract-derived checks. They are loaded and listed but do not run
# unless asked for (RuleDataGuard(enable_proposed=...) or drugname_policy).
STATUSES = ("active", "proposed")
DEFAULT_RULES_DIR = Path(__file__).parent / "rules"


@dataclass(frozen=True)
class Rule:
    id: str
    source: str
    type: str
    severity: str
    field: str | None = None
    params: dict[str, Any] = dataclasses.field(default_factory=dict)
    message: str | None = None
    status: str = "active"

    @property
    def dimension(self) -> str:
        return DIMENSION[self.type]


@dataclass(frozen=True)
class SourceRules:
    source: str
    rules: tuple[Rule, ...]
    id_fields: tuple[str, ...] = ()


def _parse_rule(source: str, raw: Any, where: str) -> Rule:
    if not isinstance(raw, dict):
        raise ValueError(f"{where}: a rule must be a mapping")
    rule_id = raw.get("id")
    if not rule_id or not isinstance(rule_id, str):
        raise ValueError(f"{where}: every rule needs a text id")
    where = f"{where} rule {rule_id}"
    rule_type = raw.get("type")
    if rule_type not in RULE_TYPES:
        raise ValueError(f"{where}: type must be one of {list(RULE_TYPES)}, got {rule_type!r}")
    severity = raw.get("severity")
    if severity not in SEVERITIES:
        raise ValueError(f"{where}: severity must be error or warning, got {severity!r}")
    status = raw.get("status", "active")
    if status not in STATUSES:
        raise ValueError(f"{where}: status must be active or proposed, got {status!r}")
    allowed = set(COMMON_KEYS) | set(PARAMS[rule_type])
    unknown = sorted(set(raw) - allowed)
    if unknown:
        raise ValueError(f"{where}: unknown key(s) {unknown} for type {rule_type}")
    for name in REQUIRED.get(rule_type, ()):
        if raw.get(name) in (None, "", []):
            raise ValueError(f"{where}: {name} is required for type {rule_type}")
    if rule_type == "max_group_size":
        if "max" not in raw:
            raise ValueError(f"{where}: max is required for type max_group_size (null = not set)")
        if raw["max"] is not None and (
            isinstance(raw["max"], bool) or not isinstance(raw["max"], int) or raw["max"] < 1
        ):
            raise ValueError(f"{where}: max must be a whole number of 1 or more, or null")
    if rule_type == "range" and not any(k in raw for k in ("min", "max", "min_exclusive")):
        raise ValueError(f"{where}: a range rule needs min, max or min_exclusive")
    if rule_type == "date_range" and not any(raw.get(k) not in (None, "") for k in ("min", "max")):
        raise ValueError(f"{where}: a date_range rule needs min or max")
    if rule_type not in TABLE_ONLY and not raw.get("field"):
        raise ValueError(f"{where}: field is required for type {rule_type}")
    if rule_type == "unique" and not isinstance(raw["fields"], list):
        raise ValueError(f"{where}: fields must be a list")
    if rule_type == "set_in" and not isinstance(raw["values"], list):
        raise ValueError(f"{where}: values must be a list")
    params = {k: raw[k] for k in PARAMS[rule_type] if k in raw}
    return Rule(
        id=rule_id,
        source=source,
        type=rule_type,
        severity=severity,
        field=raw.get("field"),
        params=params,
        message=raw.get("message"),
        status=status,
    )


def load_rules(rules_dir: str | Path | None = None) -> dict[str, SourceRules]:
    """Read every *.yaml file in rules_dir. Returns {source name (lowercase): SourceRules}."""
    folder = Path(rules_dir) if rules_dir else DEFAULT_RULES_DIR
    files = sorted(folder.glob("*.yaml"))
    if not files:
        raise ValueError(f"no .yaml rule files found in {folder}")
    by_source: dict[str, list[Rule]] = {}
    id_fields: dict[str, tuple[str, ...]] = {}
    seen_ids: dict[str, str] = {}
    for path in files:
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
        if not isinstance(data, dict) or not data.get("source"):
            raise ValueError(f"{path.name}: needs a top-level 'source'")
        source = str(data["source"]).lower()
        rules_raw = data.get("rules")
        if not isinstance(rules_raw, list) or not rules_raw:
            raise ValueError(f"{path.name}: needs a non-empty 'rules' list")
        if data.get("id_fields"):
            id_fields.setdefault(source, tuple(data["id_fields"]))
        for raw in rules_raw:
            rule = _parse_rule(source, raw, path.name)
            if rule.id in seen_ids:
                raise ValueError(
                    f"{path.name}: duplicate rule id {rule.id} (also in {seen_ids[rule.id]})"
                )
            seen_ids[rule.id] = path.name
            by_source.setdefault(source, []).append(rule)
    return {
        source: SourceRules(source, tuple(rules), id_fields.get(source, ()))
        for source, rules in by_source.items()
    }
