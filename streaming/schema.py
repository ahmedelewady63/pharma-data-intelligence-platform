"""Spark input schema for PharmaDrugEvent (mirrors contracts/event_schema.json)."""

from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), nullable=True),
        StructField("schema_version", StringType(), nullable=True),
        StructField("source", StringType(), nullable=True),
        StructField("primaryid", StringType(), nullable=True),
        StructField("caseid", StringType(), nullable=True),
        StructField("caseversion", IntegerType(), nullable=True),
        StructField("drug_seq", IntegerType(), nullable=True),
        StructField("role_cod", StringType(), nullable=True),
        StructField("drugname", StringType(), nullable=True),
        StructField("prod_ai", StringType(), nullable=True),
        StructField("route", StringType(), nullable=True),
        StructField("dose_form", StringType(), nullable=True),
        StructField("dose_amt", DoubleType(), nullable=True),
        StructField("dose_unit", StringType(), nullable=True),
        StructField("dose_freq", StringType(), nullable=True),
        StructField("nda_num", StringType(), nullable=True),
        StructField("reactions", ArrayType(StringType()), nullable=True),
        StructField("outcomes", ArrayType(StringType()), nullable=True),
        StructField("age", DoubleType(), nullable=True),
        StructField("age_cod", StringType(), nullable=True),
        StructField("sex", StringType(), nullable=True),
        StructField("occp_cod", StringType(), nullable=True),
        StructField("reporter_country", StringType(), nullable=True),
        StructField("occr_country", StringType(), nullable=True),
        StructField("event_dt", StringType(), nullable=True),
        StructField("fda_dt", StringType(), nullable=True),
        StructField("produced_at", StringType(), nullable=True),
    ]
)

# Name of the extra column that keeps the raw text of a line/message Spark could not parse.
CORRUPT_COLUMN = "_corrupt_record"

# What Spark actually reads: the contract fields + the corrupt-record column.
# (A new StructType: StructType.add() would modify EVENT_SCHEMA in place.)
INPUT_SCHEMA = StructType(
    [*EVENT_SCHEMA.fields, StructField(CORRUPT_COLUMN, StringType(), nullable=True)]
)
