import csv
import json
import re
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import yaml

from common.interfaces import MatchStatus, QualityStatus
from ingestion import egypt as egypt_ingestion
from ingestion import faers as faers_ingestion
from ingestion import nadac as nadac_ingestion
from ingestion import ndc as ndc_ingestion
from ingestion import rxnorm as rxnorm_ingestion
from ingestion import utils as ingestion_utils
from matching.pipeline import (
    MATCH_DRUG_SCHEMA,
    MATCH_PRODUCT_EG_SCHEMA,
    MATCH_PRODUCT_US_SCHEMA,
)

ROOT = Path(__file__).resolve().parents[1]
TYPE_MAP = {
    "varchar": pa.string(),
    "integer": pa.int32(),
    "double": pa.float64(),
    "date": pa.date32(),
}


def _schema(module, current_name, legacy_name):
    """Support current M1 schema names and names used by the starter branch."""
    if hasattr(module, current_name):
        return getattr(module, current_name)
    return getattr(module, legacy_name)


STAGING_SCHEMAS = {
    "stg_faers_demo": _schema(faers_ingestion, "FAERS_DEMO_SCHEMA", "DEMO_SCHEMA"),
    "stg_faers_drug": _schema(faers_ingestion, "FAERS_DRUG_SCHEMA", "DRUG_SCHEMA"),
    "stg_faers_reac": _schema(faers_ingestion, "FAERS_REAC_SCHEMA", "REAC_SCHEMA"),
    "stg_faers_outc": _schema(faers_ingestion, "FAERS_OUTC_SCHEMA", "OUTC_SCHEMA"),
    "stg_rxnorm_concept": _schema(rxnorm_ingestion, "RXNORM_CONCEPT_SCHEMA", "CONCEPT_SCHEMA"),
    "stg_rxnorm_ndc": _schema(rxnorm_ingestion, "RXNORM_NDC_SCHEMA", "NDC_SCHEMA"),
    "stg_rxnorm_relation": _schema(rxnorm_ingestion, "RXNORM_RELATION_SCHEMA", "RELATION_SCHEMA"),
    "stg_ndc_product": _schema(ndc_ingestion, "NDC_PRODUCT_SCHEMA", "PRODUCT_SCHEMA"),
    "stg_ndc_package": _schema(ndc_ingestion, "NDC_PACKAGE_SCHEMA", "PACKAGE_SCHEMA"),
    "stg_nadac": nadac_ingestion.NADAC_SCHEMA,
    "stg_eg_product": egypt_ingestion.EGYPT_SCHEMA,
}


def load_yaml(name):
    return yaml.safe_load((ROOT / "contracts" / name).read_text(encoding="utf-8"))


def test_enums_match_code():
    enums = load_yaml("enums.yaml")
    assert enums["match_status"] == [s.value for s in MatchStatus]
    assert enums["quality_status"] == [s.value for s in QualityStatus]


def test_model_foreign_keys_point_to_existing_tables():
    model = load_yaml("contracts.yaml")["model"]
    for table, spec in model.items():
        for col in spec["columns"]:
            match = re.search(r"fk -> ([a-z_]+)", str(col))
            if match:
                assert match.group(1) in model, f"{table}: {col} points to unknown table"


def test_model_has_expected_shape():
    model = load_yaml("contracts.yaml")["model"]
    assert sum(name.startswith("dim_") for name in model) == 16
    assert sum(name.startswith("fact_") for name in model) == 5


def test_event_schema_is_consistent():
    schema = json.loads((ROOT / "contracts" / "event_schema.json").read_text(encoding="utf-8"))
    assert set(schema["required"]) <= set(schema["properties"])


def test_every_ingestion_schema_matches_yaml_contract():
    contracts = load_yaml("contracts.yaml")
    contract_tables = {
        **contracts["staging_faers"],
        **contracts["staging_reference"],
    }
    assert set(STAGING_SCHEMAS) == set(contract_tables)

    for table, schema in STAGING_SCHEMAS.items():
        fields = contract_tables[table]["columns"]
        expected = pa.schema(
            [
                pa.field(
                    field["name"],
                    TYPE_MAP[field["type"]],
                    nullable=field["nullable"],
                )
                for field in fields
            ]
        )
        assert schema.equals(expected, check_metadata=False), table


def test_staging_audit_checks_duplicate_grain_without_creating_output_files(tmp_path, monkeypatch):
    staging_dir = tmp_path / "staging"
    staging_dir.mkdir()
    parquet_path = staging_dir / "stg_faers_drug.parquet"
    pq.write_table(
        pa.table(
            {"primaryid": ["p1", "p1", "p2"], "drug_seq": [1, 1, 1], "drugname": ["A", "A", "B"]}
        ),
        parquet_path,
    )
    parquet_path.with_suffix(".profile.json").write_text(
        json.dumps({"raw_rows": 3, "staged_rows": 3, "dropped_rows": 0}),
        encoding="utf-8",
    )
    monkeypatch.setattr(
        ingestion_utils,
        "STAGING_AUDIT_KEYS",
        {"stg_faers_drug": ("primaryid", "drug_seq")},
    )

    report = ingestion_utils.audit_staging(staging_dir)

    assert report[0]["duplicate_rows"] == 1
    assert report[0]["staged_rows"] == 3
    assert {path.name for path in staging_dir.iterdir()} == {
        "stg_faers_drug.parquet",
        "stg_faers_drug.profile.json",
    }


def test_faers_out_of_range_event_date_and_child_rows_are_rejected(tmp_path):
    raw_dir = tmp_path / "raw"
    staging_dir = tmp_path / "staging"
    raw_dir.mkdir()

    def write_faers(name, columns, rows):
        with (raw_dir / name).open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=columns, delimiter="$", lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)

    write_faers(
        "DEMO_TEST.txt",
        [
            "primaryid", "caseid", "caseversion", "event_dt", "fda_dt", "age", "age_cod",
            "sex", "occp_cod", "reporter_country", "occr_country",
        ],
        [
            {"primaryid": "good", "caseid": "case-good", "caseversion": "1",
             "event_dt": "20200101", "fda_dt": "20200102", "sex": "F"},
            {"primaryid": "bad", "caseid": "case-bad", "caseversion": "1",
             "event_dt": "50230906", "fda_dt": "20200102", "sex": "M"},
        ],
    )
    write_faers(
        "DRUG_TEST.txt",
        ["primaryid", "drug_seq", "role_cod", "drugname", "prod_ai", "route", "nda_num",
         "dose_amt", "dose_unit", "dose_form", "dose_freq"],
        [
            {"primaryid": "good", "drug_seq": "1", "drugname": "GOOD DRUG"},
            {"primaryid": "bad", "drug_seq": "1", "drugname": "BAD DATE DRUG"},
        ],
    )
    write_faers(
        "REAC_TEST.txt",
        ["primaryid", "pt"],
        [{"primaryid": "good", "pt": "RASH"}, {"primaryid": "bad", "pt": "FEVER"}],
    )
    write_faers(
        "OUTC_TEST.txt",
        ["primaryid", "outc_cod"],
        [
            {"primaryid": "good", "outc_cod": "OT"},
            {"primaryid": "bad", "outc_cod": "OT"},
        ],
    )

    faers_ingestion.process_faers(raw_dir, staging_dir)

    for table in ("demo", "drug", "reac", "outc"):
        path = staging_dir / f"stg_faers_{table}.parquet"
        assert pq.read_table(path)["primaryid"].to_pylist() == ["good"]
    with (staging_dir / "rejected" / "faers_demo_rejected.csv").open(
        newline="", encoding="utf-8-sig"
    ) as handle:
        rejected = list(csv.DictReader(handle))
    assert any(
        row["primaryid"] == "bad" and "outside accepted range" in row["reason"]
        for row in rejected
    )


def test_matching_schemas_match_yaml_contract_and_enums():
    contracts = load_yaml("contracts.yaml")["matching"]
    schemas = {
        "match_drug": MATCH_DRUG_SCHEMA,
        "match_product_us": MATCH_PRODUCT_US_SCHEMA,
        "match_product_eg": MATCH_PRODUCT_EG_SCHEMA,
    }
    enums = load_yaml("enums.yaml")
    assert set(enums["match_status"]) == {status.value for status in MatchStatus}

    for table, schema in schemas.items():
        fields = contracts[table]["columns"]
        expected = pa.schema(
            [
                pa.field(field["name"], TYPE_MAP[field["type"]], nullable=field["nullable"])
                for field in fields
            ]
        )
        assert schema.equals(expected, check_metadata=False), table

        method_note = next(
            field.get("note", "") for field in fields if field["name"] == "match_method"
        )
        assert "conflict" not in method_note
        status_note = next(
            field.get("note", "") for field in fields if field["name"] == "match_status"
        )
        for status in enums["match_status"]:
            assert status in status_note
