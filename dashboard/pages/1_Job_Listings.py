"""
dashboard/pages/1_Job_Listings.py
----------------------------------
Job search and listings page.
Streamlit automatically adds this to the sidebar navigation
because it lives in the pages/ folder.

Users can filter by source, contract type, location, and keyword.
Each offer shows a freshness badge (color-coded by freshness_score).
"""

import streamlit as st
import pandas as pd
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
from queries import get_job_listings

st.set_page_config(page_title="Job Listings", layout="wide")

st.title("Job Listings")
st.caption("Browse and filter all job offers from Adzuna and Remotive.")

# ── Filters ───────────────────────────────────────────────────────────────────

col1, col2, col3, col4 = st.columns(4)

with col1:
    source = st.selectbox(
        "Source",
        ["all", "adzuna", "remotive"],
        format_func=lambda x: {"all": "All", "adzuna": "Adzuna", "remotive": "Remotive"}[x],
    )
with col2:
    contract = st.selectbox(
        "Contract type",
        ["all", "CDI", "CDD / Freelance", "Stage", "Temps partiel", "Non précisé"],
    )
with col3:
    location = st.text_input("Location (city or zone)", placeholder="Paris, Europe...")
with col4:
    search = st.text_input("Search title or company", placeholder="data engineer...")

limit = st.slider("Max results", min_value=10, max_value=200, value=50, step=10)

# ── Results ───────────────────────────────────────────────────────────────────

try:
    df = get_job_listings(
        source=source,
        contract_type=contract,
        location=location,
        search=search,
        limit=limit,
    )

    st.caption(f"{len(df)} offers found")

    if df.empty:
        st.info("No offers match your filters.")
    else:
        # Freshness badge colors
        freshness_colors = {5: "🟢", 4: "🟡", 3: "🟠", 2: "🔴", 1: "⚫"}

        for _, row in df.iterrows():
            badge = freshness_colors.get(row["freshness_score"], "⚫")
            days = int(row["days_since_posted"]) if pd.notna(row["days_since_posted"]) else "?"
            days_label = "today" if days == 0 else f"{days}d ago"

            with st.expander(f"{badge} {row['title']} — {row['company'] or 'Unknown'} · {row['location'] or '?'} · {days_label}"):
                c1, c2, c3 = st.columns(3)
                c1.markdown(f"**Source:** {row['source'].capitalize()}")
                c2.markdown(f"**Contract:** {row['contract_type']}")
                c3.markdown(f"**Salary:** {row['salary_raw'] or 'Not specified'}")

                if row["tags"] and len(row["tags"]) > 0:
                    tags_str = " · ".join(row["tags"][:10])
                    st.caption(f"Technologies: {tags_str}")

                col_link, col_date = st.columns([1, 3])
                col_link.link_button("View offer", row["url"] or "#")
                col_date.caption(f"Published: {str(row['published_at'])[:10]}")

except Exception as e:
    st.error(f"Could not load listings: {e}")
    st.caption("Make sure the dbt pipeline has run and /data/job_market.duckdb exists.")