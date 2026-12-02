"""Interactive visual dashboard for the Pharma Data Intelligence warehouse."""
from __future__ import annotations

import os
from pathlib import Path

import duckdb
import pandas as pd
import streamlit as st


DB_PATH = Path(os.environ.get("DIR_DATA", "data")) / "warehouse" / "pharma.duckdb"
DATA_DIR = Path(os.environ.get("DIR_DATA", "data"))

st.set_page_config(
    page_title="Pharma Data Intelligence",
    page_icon="💊",
    layout="wide",
)

st.title("💊 Pharma Data Intelligence Platform")
st.caption("Batch and streaming analytics across FAERS, drug reference, and pricing data.")
st.warning(
    "FAERS reports do not establish causality. NADAC is pharmacy acquisition cost, "
    "not a patient or retail price. Egyptian catalog prices are unofficial. "
    "An RxNorm match does not establish clinical interchangeability."
)

if not DB_PATH.exists():
    st.error(f"Warehouse database not found: {DB_PATH}. Run the dbt warehouse build first.")
    st.stop()


@st.cache_resource
def get_con():
    """The dashboard only reads the DuckDB warehouse."""
    return duckdb.connect(str(DB_PATH), read_only=True)


@st.cache_data(ttl=300)
def query(sql: str) -> pd.DataFrame:
    return get_con().execute(sql).fetchdf()


def read_dq_files(name: str) -> pd.DataFrame | None:
    folder = DATA_DIR / "processed" / "dataguard" / name
    if folder.is_dir():
        paths = sorted(folder.glob("*.parquet"))
        if paths:
            frames = [pd.read_parquet(path) for path in paths]
            return pd.concat(frames, ignore_index=True)
    file_path = DATA_DIR / "processed" / "dataguard" / f"{name}.parquet"
    if file_path.is_file():
        return pd.read_parquet(file_path)
    return None


pages = ["Safety", "Matching", "Data Quality", "Cost", "Streaming"]
page = st.sidebar.radio("Dashboard", pages)

if page == "Safety":
    st.header("Safety — FAERS reports")
    reports = int(query("select count(*) - 1 as n from dim_report")["n"].iloc[0])
    drugs = int(query("select count(*) as n from fact_report_drug")["n"].iloc[0])
    reactions = int(query("select count(*) as n from fact_report_reaction")["n"].iloc[0])
    c1, c2, c3 = st.columns(3)
    c1.metric("Retained reports", f"{reports:,}")
    c2.metric("Drug records", f"{drugs:,}")
    c3.metric("Reaction records", f"{reactions:,}")

    left, right = st.columns(2)
    with left:
        st.subheader("Most reported drugs")
        top_drugs = query(
            "select drug, reports from mart_top_drugs_by_reports "
            "order by reports desc limit 12"
        )
        st.bar_chart(top_drugs.set_index("drug"), y="reports", use_container_width=True)
        with st.expander("View the drug counts"):
            st.dataframe(top_drugs, use_container_width=True, hide_index=True)

    with right:
        st.subheader("Most reported drug–reaction pairs")
        pairs = query(
            "select drug || ' — ' || reaction as pair, reports "
            "from mart_reactions_per_drug order by reports desc limit 12"
        )
        st.bar_chart(pairs.set_index("pair"), y="reports", use_container_width=True)
        with st.expander("View the drug–reaction counts"):
            st.dataframe(pairs, use_container_width=True, hide_index=True)

    st.subheader("Reported outcomes")
    outcomes = query(
        "select o.outc_cod as outcome, count(distinct f.report_key) as reports "
        "from fact_report_outcome f join dim_outcome o on o.outcome_key = f.outcome_key "
        "group by 1 order by 2 desc"
    )
    st.bar_chart(outcomes.set_index("outcome"), y="reports", use_container_width=True)

elif page == "Matching":
    st.header("Matching overview")
    summary = query("select * from mart_match_summary order by drugs desc")
    total = int(summary["drugs"].sum()) if not summary.empty else 0
    statuses = summary["match_status"].astype(str).str.upper() if not summary.empty else pd.Series(dtype=str)
    matched = int(summary.loc[statuses == "MATCHED", "drugs"].sum()) if not summary.empty else 0
    unknown = (
        float((summary["unknown_pct"] * summary["drugs"]).sum() / total)
        if total and "unknown_pct" in summary
        else 0.0
    )
    confidence = (
        float((summary["avg_confidence"].fillna(0) * summary["drugs"]).sum() / total)
        if total and "avg_confidence" in summary
        else 0.0
    )
    c1, c2, c3 = st.columns(3)
    c1.metric("Drug dimension rows", f"{total:,}")
    c2.metric("Matched rows", f"{matched:,}")
    c3.metric("Unknown RxNorm key", f"{unknown:.1f}%")

    left, right = st.columns(2)
    with left:
        st.subheader("Results by match status")
        st.bar_chart(summary.set_index("match_status"), y="drugs", use_container_width=True)
    with right:
        st.subheader("Average confidence by status")
        st.bar_chart(summary.set_index("match_status"), y="avg_confidence", use_container_width=True)

    st.subheader("Match summary")
    st.dataframe(summary, use_container_width=True, hide_index=True)
    st.caption(f"Weighted average confidence: {confidence:.3f}")
    st.info("An Unknown RxNorm key indicates that no RxNorm concept was assigned in the batch model.")

elif page == "Data Quality":
    st.header("Data quality — DataGuard")
    summary = read_dq_files("quality_summary")
    metrics = read_dq_files("quality_metrics")

    if summary is not None and not summary.empty:
        by_source = summary.groupby("source", as_index=False).agg(
            table_score=("table_score", "mean"),
            rows=("rows", "sum"),
            accepted=("accepted", "sum"),
            needs_review=("needs_review", "sum"),
            rejected=("rejected", "sum"),
        )
        c1, c2, c3 = st.columns(3)
        c1.metric("Tables checked", f"{by_source['source'].nunique():,}")
        c2.metric("Rows reviewed", f"{int(by_source['rows'].sum()):,}")
        c3.metric("Rejected rows", f"{int(by_source['rejected'].sum()):,}")
        st.subheader("Quality score by source")
        chart = by_source.set_index("source")[["table_score"]]
        st.bar_chart(chart, y="table_score", use_container_width=True)
        with st.expander("View source-level quality totals"):
            st.dataframe(by_source, use_container_width=True, hide_index=True)
    else:
        st.info("No DataGuard quality_summary files were found under data/processed/dataguard.")

    if metrics is not None and not metrics.empty:
        st.subheader("Failed checks by quality dimension")
        failures = metrics.groupby("dimension", as_index=False)["failed"].sum()
        st.bar_chart(failures.set_index("dimension"), y="failed", use_container_width=True)
        with st.expander("View rule-level metrics"):
            st.dataframe(metrics, use_container_width=True, hide_index=True)
    else:
        st.info("No DataGuard quality_metrics files were found.")

    for name, label in [
        ("rejected_records", "Rejected records"),
        ("incident_log", "Incident log"),
        ("needs_review_records", "Needs review"),
    ]:
        detail = read_dq_files(name)
        if detail is not None and not detail.empty:
            with st.expander(f"{label} ({len(detail):,} rows)"):
                st.dataframe(detail.head(500), use_container_width=True, hide_index=True)

elif page == "Cost":
    st.header("Medicine pricing")
    left, right = st.columns(2)
    with left:
        st.subheader("NADAC — USD per pharmacy unit")
        st.caption("NADAC is pharmacy acquisition cost, not retail or patient price.")
        nadac = query(
            "select ndc, ndc_description, nadac_per_unit, pricing_unit "
            "from mart_nadac_price_latest where nadac_per_unit is not null "
            "order by nadac_per_unit desc limit 12"
        )
        if not nadac.empty:
            st.bar_chart(nadac.set_index("ndc"), y="nadac_per_unit", use_container_width=True)
            with st.expander("View highest NADAC values"):
                st.dataframe(nadac, use_container_width=True, hide_index=True)
        else:
            st.info("No NADAC prices are available in the warehouse.")

    with right:
        st.subheader("Egyptian catalog — EGP")
        st.caption("Community catalog prices are unofficial and are not converted to USD.")
        egypt = query(
            "select commercial_name_en, manufacturer, price_egp "
            "from mart_eg_product_prices where price_egp is not null "
            "order by price_egp desc limit 12"
        )
        if not egypt.empty:
            st.bar_chart(egypt.set_index("commercial_name_en"), y="price_egp", use_container_width=True)
            with st.expander("View highest Egyptian catalog prices"):
                st.dataframe(egypt, use_container_width=True, hide_index=True)
        else:
            st.info("No Egyptian catalog prices are available in the warehouse.")

elif page == "Streaming":
    st.header("Streaming pipeline — M5")
    batches = query("select * from mart_m5_batch_summary order by batch_id")
    statuses = query("select * from mart_m5_status_summary")

    if not batches.empty:
        totals = batches[["input_rows", "processed_rows", "rejected_rows", "needs_review_rows"]].sum()
        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Input events", f"{int(totals['input_rows']):,}")
        c2.metric("Processed", f"{int(totals['processed_rows']):,}")
        c3.metric("Rejected", f"{int(totals['rejected_rows']):,}")
        c4.metric("Needs review", f"{int(totals['needs_review_rows']):,}")

        st.subheader("Events per micro-batch")
        st.line_chart(
            batches.set_index("batch_id")[["input_rows", "processed_rows", "rejected_rows", "needs_review_rows"]],
            use_container_width=True,
        )
        with st.expander("View batch metrics"):
            st.dataframe(batches, use_container_width=True, hide_index=True)
    else:
        st.info("No streaming metrics are available yet. Run M5 and extract its SQL Server tables.")

    processed_statuses = statuses[statuses["stream"] == "processed"] if not statuses.empty else statuses
    if not processed_statuses.empty:
        st.subheader("Processed events by match status")
        st.bar_chart(
            processed_statuses.set_index("status")[["events", "of_which_needs_review", "linked_to_rxnorm"]],
            use_container_width=True,
        )
        with st.expander("View streaming status counts"):
            st.dataframe(statuses, use_container_width=True, hide_index=True)

st.caption(
    "RxNorm attribution: RxNorm is a registered trademark of the U.S. National Library of Medicine. "
    "This product uses RxNorm data but is not endorsed or certified by NLM."
)
