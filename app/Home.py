import streamlit as st
import pandas as pd
import plotly.express as px

st.set_page_config(
    page_title="BharatBank Intelligence",
    page_icon="🏦",
    layout="wide",
    initial_sidebar_state="expanded"
)

# ---------------- CUSTOM CSS ----------------

st.markdown("""
<style>
[data-testid="stSidebar"] {
    background-color: #0F1D35;
}

[data-testid="stSidebar"] * {
    color: #FFFFFF;
}

[data-testid="stMetric"] {
    background-color: white;
    padding: 20px;
    border-radius: 14px;
    border: 1px solid #E2E8F0;
    box-shadow: 0 3px 10px rgba(0,0,0,0.05);
}

.block-container {
    padding-top: 2rem;
    padding-bottom: 2rem;
}

[data-testid="stMetricValue"] {
    font-size: 32px;
    font-weight: 700;
}

h1, h2, h3 {
    color: #0F172A;
}

.stPlotlyChart {
    background: white;
    border-radius: 12px;
    padding: 8px;
}

</style>
""", unsafe_allow_html=True)

# ---------------- SIDEBAR ----------------

with st.sidebar:

    st.markdown("# 🏦 BharatBank")
    st.markdown("### Intelligence")
    st.caption("Banking Analytics & Risk Monitoring")

    st.divider()

    page = st.radio(
        "Navigation",
        [
            "Executive Overview",
            "Transactions",
            "UPI Monitoring",
            "Fraud Alerts",
            "Loan Analytics",
            "Branch Analytics",
            "Account Analytics",
            "Data Quality",
            "Pipeline Health",
            "Reports",
            "Settings"
        ],
        label_visibility="collapsed"
    )

    st.divider()

    st.markdown("🟢 **Frontend Online**")
    st.caption("Version 0.1.0")
    st.caption("Development Mode")

# ---------------- HEADER ----------------

st.title(f"BharatBank — {page}")

st.caption(
    "Banking transactions, analytics and risk monitoring"
)

st.warning(
    "DEMO MODE: Dashboard charts and financial values "
    "use illustrative data. Live ETL integration is pending."
)

# ---------------- OVERVIEW ----------------

if page == "Executive Overview":

    c1, c2, c3, c4 = st.columns(4)

    c1.metric(
        "Core Kafka Messages",
        "8,555"
    )

    c2.metric(
        "UPI Success Rate",
        "98.2%",
        "+0.6%"
    )

    c3.metric(
        "Fraud Alerts",
        "24",
        "+4",
        delta_color="inverse"
    )

    c4.metric(
        "Total Loan Amount",
        "₹42.7 Cr",
        "+3.8%"
    )

    st.caption(
        "Core Kafka message count is from Q1 verification. "
        "Other KPIs are demonstration values."
    )

    # Sample transaction trend

    trend = pd.DataFrame({
        "Date": pd.date_range(
            "2026-10-01",
            periods=7
        ),
        "Transactions": [
            1050, 1280, 1450,
            1320, 1540, 1750, 1690
        ]
    })

    channels = pd.DataFrame({
        "Channel": [
            "UPI", "ATM",
            "POS", "NEFT/IMPS"
        ],
        "Percentage": [
            65.4, 15.1, 10.3, 9.2
        ]
    })

    left, right = st.columns([1.6, 1])

    with left:

        st.subheader("Transaction Trend")

        fig = px.area(
            trend,
            x="Date",
            y="Transactions",
            markers=True,
            color_discrete_sequence=["#2563EB"]
        )

        fig.update_layout(
            height=320,
            template="plotly_white",
            margin=dict(l=10, r=10, t=10, b=10)
        )

        st.plotly_chart(
            fig,
            use_container_width=True
        )

    with right:

        st.subheader("Payment Channels")

        fig = px.pie(
            channels,
            names="Channel",
            values="Percentage",
            hole=0.65,
            color_discrete_sequence=[
                "#2563EB",
                "#F59E0B",
                "#22C55E",
                "#8B5CF6"
            ]
        )

        fig.update_layout(
            height=320,
            margin=dict(l=10, r=10, t=10, b=10)
        )

        st.plotly_chart(
            fig,
            use_container_width=True
        )

    # Branch performance

    branches = pd.DataFrame({
        "Branch": [
            "Mumbai", "Pune",
            "Delhi", "Bengaluru",
            "Hyderabad"
        ],
        "Transactions": [
            1762, 1348, 1120, 916, 742
        ]
    })

    alerts = pd.DataFrame({
        "Card": [
            "CARD-001",
            "CARD-002",
            "CARD-003"
        ],
        "Amount": [
            45000,
            75000,
            250
        ],
        "Alert": [
            "Impossible Travel",
            "High Value Magstripe",
            "Card Testing"
        ],
        "Status": [
            "Open",
            "Open",
            "In Review"
        ]
    })

    left, right = st.columns([1, 1.4])

    with left:

        st.subheader("Top Performing Branches")

        fig = px.bar(
            branches.sort_values("Transactions"),
            x="Transactions",
            y="Branch",
            orientation="h",
            color_discrete_sequence=["#2563EB"]
        )

        fig.update_layout(
            height=300,
            template="plotly_white",
            margin=dict(l=10, r=10, t=10, b=10)
        )

        st.plotly_chart(
            fig,
            use_container_width=True
        )

    with right:

        st.subheader("Recent Fraud Alerts")

        st.dataframe(
            alerts,
            use_container_width=True,
            hide_index=True
        )

    # Verified project progress

    st.divider()

    st.subheader("Verified Project Statistics")

    a, b, c, d = st.columns(4)

    a.metric("Banking Messages", "9,988")
    b.metric("Unique Account Keys", "3,390")
    c.metric("Kafka Topics", "11")
    d.metric("Partition Violations", "0")

    st.progress(
        1 / 20,
        text="Core ETL practical progress: 1/20 questions"
    )

# ---------------- OTHER PAGES ----------------

else:

    dependencies = {
        "Transactions": "Q3-Q5 and Q9",
        "UPI Monitoring": "Q10 and Q15",
        "Fraud Alerts": "Q14",
        "Loan Analytics": "Q13",
        "Branch Analytics": "Q9, Q12 and Q16",
        "Account Analytics": "Q8 and Q12",
        "Data Quality": "Q4, Q5 and Q11",
        "Pipeline Health": "Q17-Q19",
        "Reports": "Q12, Q13 and Q16",
        "Settings": "Frontend configuration"
    }

    st.info(
        f"This module will be connected after "
        f"implementing {dependencies[page]}."
    )

    st.subheader("Module Status")

    st.write("Navigation: Ready")
    st.write("Backend integration: Pending")

st.divider()

st.caption(
    "BharatBank Intelligence | "
    "Kafka • PySpark • Delta Lake • PostgreSQL"
)
