"""Shows saved results of the fraud pipeline. It reads CSV files only and never connects to Databricks."""
from pathlib import Path

import pandas as pd
import streamlit as st

DATA = Path(__file__).parent / "data"
REPO = "https://github.com/prakathi-gif/banking-fraud-pipeline"
BLUE, ORANGE = "#257de0", "#f47230"


def load_csv(name):
    """Read one saved result. If the file is missing, say so and let the rest of the page load."""
    path = DATA / f"{name}.csv"
    if not path.exists():
        st.error(f"Missing file: streamlit_app/data/{name}.csv. Run its query in export_queries.sql and save the result there.")
        return None
    return pd.read_csv(path)


st.set_page_config(page_title="Banking Fraud Pipeline", page_icon="💳", layout="wide")
st.title("Banking Fraud Detection Pipeline")
st.write("A Databricks pipeline that is deliberately given bad data, and proves it can handle it.")
st.info("Saved results from a Databricks run. All data is synthetic.")
st.link_button("View the code on GitHub", REPO)

# ---------- Headline numbers ----------
headline = load_csv("headline")
if headline is not None:
    h = headline.iloc[0]
    row1 = st.columns(3)
    row1[0].metric("Clean transactions", f"{h['clean_transactions']:,.0f}", border=True)
    row1[1].metric("Alerts from active rules", f"{h['active_alerts']:,.0f}", border=True)
    row1[2].metric("Rows waiting in quarantine", f"{h['open_quarantine']:,.0f}", border=True)
    row2 = st.columns(3)
    row2[0].metric("Precision", f"{h['test_precision']:.1%}", border=True,
                   help="Of the transactions the rules flagged, how many were really fraud. Tested on July to December 2020.")
    row2[1].metric("Recall", f"{h['test_recall']:.1%}", border=True,
                   help="Of all the fraud, how much the rules flagged. Tested on July to December 2020.")
    row2[2].metric("Reliability checks passed", f"{h['tests_passed']:.0%}", border=True)

# ---------- How it works ----------
st.header("How the pipeline works")
layers = st.columns(4)
layers[0].markdown("**1. Landing**\n\nMonthly files arrive. Some have bad rows, late rows or a new column, added on purpose.")
layers[1].markdown("**2. Bronze**\n\nLoads only new files and keeps every row as it arrived.")
layers[2].markdown("**3. Silver**\n\nChecks and masks each row. Good rows are merged in. Bad rows go to quarantine with a reason.")
layers[3].markdown("**4. Gold**\n\nBuilds customer and merchant tables, a daily summary and fraud alerts.")

# ---------- Monthly charts ----------
monthly = load_csv("monthly")
if monthly is not None:
    st.header("Transactions by month")
    left, right = st.columns(2)
    left.subheader("All transactions")
    left.bar_chart(monthly, x="month", y="transactions", x_label="Month", y_label="Transactions", color=BLUE)
    right.subheader("Flagged transactions")
    right.bar_chart(monthly, x="month", y="flagged", x_label="Month", y_label="Flagged transactions", color=BLUE)

# ---------- Data quality and rule quality ----------
left, right = st.columns(2)
with left:
    st.header("Bad rows added and handled")
    st.caption("Handled means quarantined, skipped as a copy or, for late rows, loaded.")
    bad_rows = load_csv("bad_rows")
    if bad_rows is not None:
        # One row per issue, with an Added and a Handled column
        table = bad_rows.pivot(index="issue", columns="stage", values="row_count")
        st.bar_chart(table, x_label="Issue", y_label="Rows", color=[BLUE, ORANGE], stack=False)
        st.dataframe(table, column_config={"issue": "Issue"})

with right:
    st.header("Rule quality by version")
    st.caption("Tested on July to December 2020. Limits were chosen on earlier months.")
    quality = load_csv("rule_quality")
    if quality is not None:
        quality["score"] = quality["score"] * 100
        table = quality.pivot(index="version", columns="measure", values="score")
        st.bar_chart(table, x_label="Rules", y_label="Score (%)", color=[BLUE, ORANGE], stack=False)
        percent = st.column_config.NumberColumn(format="%.1f%%")
        st.dataframe(table, column_config={"version": "Rules", "Precision": percent, "Recall": percent})

# ---------- Latest alerts ----------
st.header("Latest alerts")
alerts = load_csv("latest_alerts")
if alerts is not None:
    alerts["trans_ts"] = pd.to_datetime(alerts["trans_ts"])
    rule = st.selectbox("Filter by rule", ["All rules"] + sorted(alerts["rule"].unique()))
    if rule != "All rules":
        alerts = alerts[alerts["rule"] == rule]
    st.caption(f"Showing {len(alerts)} alerts, newest first. Cards show only the last 4 digits. "
               "One transaction can raise more than one alert.")
    st.dataframe(alerts, hide_index=True, column_config={
        "trans_ts": st.column_config.DatetimeColumn("Time", format="YYYY-MM-DD HH:mm", timezone="UTC"),
        "card": "Card",
        "merchant": "Merchant",
        "amount": st.column_config.NumberColumn("Amount", format="%.2f"),
        "rule": "Rule",
    })
