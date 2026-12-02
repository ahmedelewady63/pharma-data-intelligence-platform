"""Batch readers and contract-shaped Parquet outputs for Member 2."""

from __future__ import annotations

import json
import logging
import re
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any, Iterable, Iterator

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from matching.engine import MatchChoice, RxNormMatcher

logger = logging.getLogger("matching.pipeline")

MATCH_DRUG_SCHEMA = pa.schema(
    [
        pa.field("drugname", pa.string(), nullable=True),
        pa.field("prod_ai", pa.string(), nullable=True),
        pa.field("RXCUI", pa.string(), nullable=True),
        pa.field("match_method", pa.string(), nullable=False),
        pa.field("match_status", pa.string(), nullable=False),
        pa.field("match_score", pa.float64(), nullable=False),
    ]
)
MATCH_PRODUCT_US_SCHEMA = pa.schema(
    [
        pa.field("productndc", pa.string(), nullable=False),
        pa.field("RXCUI", pa.string(), nullable=True),
        pa.field("match_method", pa.string(), nullable=False),
        pa.field("match_status", pa.string(), nullable=False),
        pa.field("match_score", pa.float64(), nullable=False),
    ]
)
MATCH_PRODUCT_EG_SCHEMA = pa.schema(
    [
        pa.field("commercial_name_en", pa.string(), nullable=False),
        pa.field("RXCUI", pa.string(), nullable=True),
        pa.field("match_method", pa.string(), nullable=False),
        pa.field("match_status", pa.string(), nullable=False),
        pa.field("match_score", pa.float64(), nullable=False),
    ]
)

_INPUT_FILES = {
    "faers_drug": "stg_faers_drug.parquet",
    "rxnorm_concept": "stg_rxnorm_concept.parquet",
    "rxnorm_ndc": "stg_rxnorm_ndc.parquet",
    "rxnorm_relation": "stg_rxnorm_relation.parquet",
    "ndc_product": "stg_ndc_product.parquet",
    "ndc_package": "stg_ndc_package.parquet",
    "egypt_product": "stg_eg_product.parquet",
}


def _sql_path(path: Path) -> str:
    return "'" + path.resolve().as_posix().replace("'", "''") + "'"


def _safe_component(value: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", value) or "x"


def _source_sql(path: Path, rejected_path: Path | None = None) -> str:
    """Read a Parquet source, optionally excluding exact rows rejected by DataGuard."""
    if rejected_path is None:
        return f"SELECT * FROM read_parquet({_sql_path(path)})"
    return (
        f"SELECT * EXCLUDE (file_row_number) "
        f"FROM read_parquet({_sql_path(path)}, file_row_number = true) AS src "
        f"WHERE NOT EXISTS (SELECT 1 FROM read_parquet({_sql_path(rejected_path)}) AS bad "
        "WHERE bad.row_index = src.file_row_number)"
    )


def _rejected_inputs(
    staging_dir: Path, dataguard_dir: Path | None, run_id: str | None
) -> dict[str, Path]:
    if dataguard_dir is None and run_id is None:
        return {}
    if dataguard_dir is None or not run_id:
        raise ValueError("--dataguard-dir and --dataguard-run-id must be supplied together")
    safe_run_id = _safe_component(run_id)
    rejected: dict[str, Path] = {}
    for key, filename in _INPUT_FILES.items():
        source = Path(filename).stem
        path = dataguard_dir / "rejected_records" / f"{safe_run_id}__{source}.parquet"
        if not path.is_file():
            raise FileNotFoundError(
                f"DataGuard rejection output is missing for {source}: {path}"
            )
        rejected[key] = path
    return rejected


def _require_inputs(staging_dir: Path) -> dict[str, Path]:
    missing = [name for name in _INPUT_FILES.values() if not (staging_dir / name).is_file()]
    if missing:
        raise FileNotFoundError(
            f"Required staging files are missing from {staging_dir}: {', '.join(missing)}"
        )
    return {key: staging_dir / name for key, name in _INPUT_FILES.items()}


def _parquet_rows(
    con: duckdb.DuckDBPyConnection,
    path: Path,
    batch_size: int = 50_000,
    rejected_path: Path | None = None,
) -> Iterator[dict[str, Any]]:
    reader = con.execute(_source_sql(path, rejected_path)).fetch_record_batch(
        rows_per_batch=batch_size
    )
    for batch in reader:
        yield from batch.to_pylist()


def _write_rows(
    output_path: Path,
    schema: pa.Schema,
    rows: Iterable[dict[str, Any]],
    batch_size: int = 25_000,
) -> tuple[int, Counter[str], Counter[str]]:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    counts: Counter[str] = Counter()
    statuses: Counter[str] = Counter()
    output_count = 0
    buffered: list[dict[str, Any]] = []
    with pq.ParquetWriter(output_path, schema=schema, compression="zstd") as writer:
        for row in rows:
            buffered.append(row)
            counts[row["match_method"]] += 1
            statuses[row["match_status"]] += 1
            if len(buffered) >= batch_size:
                table = pa.Table.from_pylist(buffered, schema=schema)
                writer.write_table(table, row_group_size=batch_size)
                output_count += len(buffered)
                buffered.clear()
                logger.info("Processed %s rows for %s", output_count, output_path.name)
        if buffered:
            table = pa.Table.from_pylist(buffered, schema=schema)
            writer.write_table(table, row_group_size=batch_size)
            output_count += len(buffered)
    return output_count, counts, statuses


def _ndc_digits(value: object) -> str | None:
    """Return the 11-digit NDC form when its segment lengths are unambiguous."""
    text = str(value or "").strip()
    if not text:
        return None
    if "-" not in text:
        digits = "".join(character for character in text if character.isdigit())
        return digits if len(digits) == 11 else None

    parts = text.split("-")
    if len(parts) != 3 or not all(part.isdigit() for part in parts):
        return None
    widths = [len(part) for part in parts]
    if widths[0] == 4 and widths[1] == 4 and widths[2] == 2:
        targets = (5, 4, 2)
    elif widths[0] == 5 and widths[1] == 3 and widths[2] == 2:
        targets = (5, 4, 2)
    elif widths[0] == 5 and widths[1] == 4 and widths[2] == 1:
        targets = (5, 4, 2)
    elif widths == [5, 4, 2]:
        targets = (5, 4, 2)
    else:
        return None
    return "".join(part.zfill(target) for part, target in zip(parts, targets, strict=True))


def _product_key(value: object) -> str:
    return "".join(character for character in str(value or "").strip() if character.isdigit())


def _ndc_matches(
    con: duckdb.DuckDBPyConnection,
    files: dict[str, Path],
    matcher: RxNormMatcher,
    rejected: dict[str, Path] | None = None,
) -> dict[str, set[str]]:
    rejected = rejected or {}
    code_to_rxcui: dict[str, set[str]] = defaultdict(set)
    for row in _parquet_rows(con, files["rxnorm_ndc"], rejected_path=rejected.get("rxnorm_ndc")):
        if str(row.get("ATN") or "").strip().upper() != "NDC":
            continue
        if str(row.get("SAB") or "").strip().upper() != "RXNORM":
            continue
        code = _ndc_digits(row.get("ATV"))
        rxcui = str(row.get("RXCUI") or "").strip()
        if code and rxcui:
            code_to_rxcui[code].add(rxcui)

    product_to_codes: dict[str, set[str]] = defaultdict(set)
    for row in _parquet_rows(con, files["ndc_package"], rejected_path=rejected.get("ndc_package")):
        product = _product_key(row.get("productndc"))
        package_code = _ndc_digits(row.get("ndcpackagecode"))
        if product and package_code:
            product_to_codes[product].add(package_code)

    product_to_rxcui: dict[str, set[str]] = defaultdict(set)
    for product, codes in product_to_codes.items():
        for code in codes:
            product_to_rxcui[product].update(code_to_rxcui.get(code, ()))
    return product_to_rxcui


def _best_rxcui(rxcuis: Iterable[str], matcher: RxNormMatcher) -> str | None:
    values = set(rxcuis)
    if not values:
        return None
    tty_priority = {"SCD": 0, "SBD": 1, "IN": 2, "PIN": 3, "MIN": 4, "BN": 5}
    return min(
        values,
        key=lambda rxcui: (
            tty_priority.get(matcher.rxcui_to_tty.get(rxcui, ""), 99),
            rxcui,
        ),
    )


def _choice_row(choice: MatchChoice) -> dict[str, Any]:
    if choice.conflict:
        status = "CONFLICT"
    elif choice.rxcui is None:
        status = "UNMATCHED"
    elif choice.method == "fuzzy":
        status = "NEEDS_REVIEW"
    else:
        status = "MATCHED"
    return {
        "RXCUI": None if choice.conflict else choice.rxcui,
        "match_method": choice.method,
        "match_status": status,
        "match_score": choice.score,
    }


def _match_drug_rows(
    con: duckdb.DuckDBPyConnection,
    faers_path: Path,
    matcher: RxNormMatcher,
    rejected_path: Path | None = None,
) -> Iterator[dict[str, Any]]:
    query = f"SELECT DISTINCT drugname, prod_ai FROM ({_source_sql(faers_path, rejected_path)})"
    reader = con.execute(query).fetch_record_batch(rows_per_batch=50_000)
    for batch in reader:
        for row in batch.to_pylist():
            drugname = row["drugname"]
            prod_ai = row["prod_ai"]
            choice = matcher.match_faers_pair(drugname, prod_ai)
            yield {
                "drugname": drugname,
                "prod_ai": prod_ai,
                **_choice_row(choice),
            }


def _match_us_rows(
    con: duckdb.DuckDBPyConnection,
    files: dict[str, Path],
    matcher: RxNormMatcher,
    rejected: dict[str, Path] | None = None,
) -> Iterator[dict[str, Any]]:
    rejected = rejected or {}
    ndc_by_product = _ndc_matches(con, files, matcher, rejected)
    query = _source_sql(files["ndc_product"], rejected.get("ndc_product"))
    reader = con.execute(query).fetch_record_batch(rows_per_batch=25_000)
    for batch in reader:
        for row in batch.to_pylist():
            productndc = str(row.get("productndc") or "").strip()
            exact = _best_rxcui(ndc_by_product.get(_product_key(productndc), ()), matcher)
            if exact:
                choice = MatchChoice(exact, "ndc_code", 0.98)
            else:
                choice = matcher.match_product_ingredient(row.get("substancename"))
                if not choice:
                    choice = MatchChoice(None, "none", 0.0)
            yield {"productndc": productndc, **_choice_row(choice)}


def _match_egypt_rows(
    con: duckdb.DuckDBPyConnection,
    egypt_path: Path,
    matcher: RxNormMatcher,
    *,
    enable_fuzzy: bool,
    rejected_path: Path | None = None,
) -> Iterator[dict[str, Any]]:
    reader = con.execute(_source_sql(egypt_path, rejected_path)).fetch_record_batch(
        rows_per_batch=25_000
    )
    for batch in reader:
        for row in batch.to_pylist():
            commercial_name = str(row.get("commercial_name_en") or "").strip()
            if not commercial_name:
                continue
            choice = matcher.match_egypt(
                commercial_name, row.get("scientific_name"), enable_fuzzy=enable_fuzzy
            )
            yield {"commercial_name_en": commercial_name, **_choice_row(choice)}


def run_matching(
    staging_dir: Path,
    output_dir: Path,
    *,
    enable_fuzzy: bool = False,
    fuzzy_egypt: bool = False,
    dataguard_dir: Path | None = None,
    dataguard_run_id: str | None = None,
) -> dict[str, Path]:
    """Build the RxNorm index once and write the three Member 2 contract tables."""
    files = _require_inputs(staging_dir)
    rejected = _rejected_inputs(staging_dir, dataguard_dir, dataguard_run_id)
    output_dir.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(":memory:")
    try:
        matcher = RxNormMatcher(
            _parquet_rows(
                con,
                files["rxnorm_concept"],
                rejected_path=rejected.get("rxnorm_concept"),
            ),
            _parquet_rows(
                con,
                files["rxnorm_relation"],
                rejected_path=rejected.get("rxnorm_relation"),
            ),
            enable_fuzzy=enable_fuzzy,
        )
        outputs = {
            "match_drug": output_dir / "match_drug.parquet",
            "match_product_us": output_dir / "match_product_us.parquet",
            "match_product_eg": output_dir / "match_product_eg.parquet",
        }
        profiles: dict[str, dict[str, Any]] = {
            "run": {
                "fuzzy_faers": enable_fuzzy,
                "fuzzy_egypt": enable_fuzzy or fuzzy_egypt,
                "dataguard_run_id": dataguard_run_id,
                "rejected_input_rows_excluded": {
                    key: con.execute(
                        f"SELECT COUNT(*) FROM read_parquet({_sql_path(path)})"
                    ).fetchone()[0]
                    for key, path in rejected.items()
                },
            }
        }
        jobs = (
            (
                "match_drug",
                MATCH_DRUG_SCHEMA,
                _match_drug_rows(
                    con, files["faers_drug"], matcher, rejected.get("faers_drug")
                ),
            ),
            (
                "match_product_us",
                MATCH_PRODUCT_US_SCHEMA,
                _match_us_rows(con, files, matcher, rejected),
            ),
            (
                "match_product_eg",
                MATCH_PRODUCT_EG_SCHEMA,
                _match_egypt_rows(
                    con,
                    files["egypt_product"],
                    matcher,
                    enable_fuzzy=enable_fuzzy or fuzzy_egypt,
                    rejected_path=rejected.get("egypt_product"),
                ),
            ),
        )
        for name, schema, rows in jobs:
            row_count, methods, statuses = _write_rows(outputs[name], schema, rows)
            profiles[name] = {
                "rows": row_count,
                "methods": dict(sorted(methods.items())),
                "statuses": dict(sorted(statuses.items())),
            }
            logger.info("Wrote %s (%s rows): %s", name, row_count, outputs[name])

        profile_path = output_dir / "matching_profile.json"
        profile_path.write_text(
            json.dumps(profiles, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )
        outputs["matching_profile"] = profile_path
        return outputs
    finally:
        con.close()
