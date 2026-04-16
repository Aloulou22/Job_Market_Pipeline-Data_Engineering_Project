"""
dashboard/app.py
----------------
Main Streamlit entry point.
Displays the overview page with KPI cards and charts.
Sub-pages (job listings, by-tech, by-location) are in pages/.

Run locally:
    streamlit run dashboard/app.py
"""

import streamlit as st
import plotly.express as px
import plotly.graph_objects as go
from queries import (
    get_summary_metrics,
    get_top_technologies,
    get_jobs_by_contract,
    get_jobs_by_location,
    get_daily_volume,
)

# ── Page config ───────────────────────────────────────────────────────────────

st.set_page_config(
    page_title="Job Market Intelligence",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ── Sidebar ───────────────────────────────────────────────────────────────────

with st.sidebar:
    st.title("Job Market Pipeline")
    st.caption("Data Engineering Project — ISIMM")
    st.divider()
    source_filter = st.selectbox(
        "Data source",
        options=["all", "adzuna", "remotive"],
        format_func=lambda x: {"all": "All sources", "adzuna": "Adzuna (France)", "remotive": "Remotive (Remote)"}[x],
    )
    st.divider()
    st.caption("Stack: Kafka · MinIO · dbt · DuckDB · Streamlit")

# ── Header ────────────────────────────────────────────────────────────────────

st.title("Job Market Intelligence Dashboard")
st.caption("Tech jobs in France and remote — updated daily via the ingestion pipeline.")

# ── KPI cards ─────────────────────────────────────────────────────────────────

try:
    metrics = get_summary_metrics()

    c1, c2, c3, c4, c5, c6 = st.columns(6)
    c1.metric("Total offers",     f"{metrics['total_offers']:,}")
    c2.metric("Companies",        f"{metrics['total_companies']:,}")
    c3.metric("Adzuna (France)",  f"{metrics['adzuna_count']:,}")
    c4.metric("Remotive (Remote)",f"{metrics['remotive_count']:,}")
    c5.metric("Posted this week", f"{metrics['recent_offers']:,}")
    c6.metric("With salary info", f"{metrics['offers_with_salary']:,}")

except Exception as e:
    st.warning(f"Could not load metrics — make sure dbt has run and the database exists. ({e})")

st.divider()

# ── Charts row 1: Technologies + Contract types ───────────────────────────────

col1, col2 = st.columns([2, 1])

with col1:
    st.subheader("Top technologies in demand")
    try:
        df_tech = get_top_technologies(source=source_filter, top_n=15)
        if not df_tech.empty:
            fig = px.bar(
                df_tech.sort_values("offer_count"),
                x="offer_count",
                y="technology",
                orientation="h",
                color="offer_count",
                color_continuous_scale="Blues",
                labels={"offer_count": "Number of offers", "technology": ""},
            )
            fig.update_layout(
                showlegend=False,
                coloraxis_showscale=False,
                margin=dict(l=0, r=0, t=10, b=0),
                height=420,
            )
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("No technology data yet. Run the pipeline first.")
    except Exception as e:
        st.error(f"Chart error: {e}")

with col2:
    st.subheader("By contract type")
    try:
        df_contract = get_jobs_by_contract(source=source_filter)
        if not df_contract.empty:
            fig = px.pie(
                df_contract,
                names="contract_type",
                values="offer_count",
                hole=0.45,
                color_discrete_sequence=px.colors.qualitative.Set2,
            )
            fig.update_layout(
                margin=dict(l=0, r=0, t=10, b=0),
                height=420,
                legend=dict(orientation="v", x=0.8),
            )
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("No contract data yet.")
    except Exception as e:
        st.error(f"Chart error: {e}")

# ── Charts row 2: Location + Daily volume ─────────────────────────────────────

col3, col4 = st.columns([1, 2])

with col3:
    st.subheader("Top locations")
    try:
        df_loc = get_jobs_by_location(top_n=10)
        if not df_loc.empty:
            fig = px.bar(
                df_loc.sort_values("offer_count"),
                x="offer_count",
                y="location",
                orientation="h",
                color="source",
                color_discrete_map={"adzuna": "#3B82F6", "remotive": "#10B981"},
                labels={"offer_count": "Offers", "location": "", "source": "Source"},
            )
            fig.update_layout(
                margin=dict(l=0, r=0, t=10, b=0),
                height=340,
                legend=dict(orientation="h", y=-0.15),
            )
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("No location data yet.")
    except Exception as e:
        st.error(f"Chart error: {e}")

with col4:
    st.subheader("Daily ingestion volume")
    try:
        df_vol = get_daily_volume()
        if not df_vol.empty:
            fig = px.line(
                df_vol,
                x="date",
                y="offer_count",
                color="source",
                color_discrete_map={"adzuna": "#3B82F6", "remotive": "#10B981"},
                markers=True,
                labels={"offer_count": "Offers ingested", "date": "", "source": "Source"},
            )
            fig.update_layout(
                margin=dict(l=0, r=0, t=10, b=0),
                height=340,
                legend=dict(orientation="h", y=-0.15),
            )
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("No volume data yet — run the pipeline a few days to see trends.")
    except Exception as e:
        st.error(f"Chart error: {e}")

# ── Footer ────────────────────────────────────────────────────────────────────

st.divider()
st.caption("Pipeline: Adzuna API + Remotive API → Kafka → MinIO → dbt → DuckDB → Streamlit")